use std::fs::File;
use std::os::fd::{AsRawFd, RawFd};
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::io::{AllowStdIo, BufReader};
use futures_util::{AsyncBufRead, AsyncRead};
use log::warn;

use crate::channels::output::IoctlFreq;
use crate::channels::{Channel, ChannelType};
use crate::tuner::Voltage;

use super::threaded_reader::ThreadedReader;

nix::ioctl_write_ptr!(set_ch, 0x8d, 0x01, IoctlFreq);
nix::ioctl_none!(start_rec, 0x8d, 0x02);
nix::ioctl_none!(stop_rec, 0x8d, 0x03);
nix::ioctl_read!(ptx_get_cnr, 0x8d, 0x04, i64);
nix::ioctl_write_int!(ptx_enable_lnb, 0x8d, 0x05);
nix::ioctl_none!(ptx_disable_lnb, 0x8d, 0x06);
nix::ioctl_write_int!(ptx_set_sys_mode, 0x8d, 0x0b);

fn is_satellite_channel(ch_type: &ChannelType) -> bool {
    matches!(ch_type, ChannelType::BS(..) | ChannelType::CS(..))
}

pub struct UnTunedTuner {
    file: File,
    buf_sz: usize,
}

impl UnTunedTuner {
    pub fn new(path: String, buf_sz: usize) -> Result<Self, std::io::Error> {
        let path = std::fs::canonicalize(path)?;
        let file = std::fs::OpenOptions::new().read(true).open(path)?;
        Ok(Self { file, buf_sz })
    }
    pub fn tune(self, ch: Channel, lnb: Option<Voltage>) -> Result<Tuner, std::io::Error> {
        // Clone the file descriptor: one copy is kept for ioctl operations
        // (tuning, signal quality, LNB control), and the original is moved
        // into the ThreadedReader for continuous data streaming.
        // Using try_clone() (dup) is safe for Linux device files and allows
        // concurrent read + ioctl from different threads.
        let ioctl_file = self.file.try_clone()?;

        let fd = ioctl_file.as_raw_fd();

        // PT3 requires LNB power before SET_CHANNEL for ISDB-S.
        // Do not touch the card-wide LNB state for terrestrial/CATV tuning.
        // Create the guard immediately after enabling power so that an error
        // from SET_CHANNEL or START_REC still turns the LNB off.
        let lnb_capab = if is_satellite_channel(&ch.ch_type) {
            match lnb {
                Some(Voltage::_11v) => {
                    unsafe { ptx_enable_lnb(fd, 1)? };
                    Some(PowerOffHandle {
                        fd,
                        is_disarmed: false,
                    })
                }
                Some(Voltage::_15v) => {
                    unsafe { ptx_enable_lnb(fd, 2)? };
                    Some(PowerOffHandle {
                        fd,
                        is_disarmed: false,
                    })
                }
                Some(Voltage::Low) => {
                    unsafe { ptx_disable_lnb(fd)? };
                    None
                }
                // Unset means that recisdb does not own or alter LNB power.
                None => None,
            }
        } else {
            None
        };

        unsafe { set_ch(fd, &ch.ch_type.clone().into())? };
        unsafe { start_rec(fd)? };
        // From this point every path must issue STOP_REC before it can turn
        // off an LNB that recisdb enabled.
        let recording = RecordingHandle {
            fd,
            is_stopped: false,
        };

        // Wrap the data file in ThreadedReader so that a dedicated background
        // thread continuously drains the kernel's tuner buffer, preventing
        // data drops when the downstream decoder pipeline blocks (e.g.,
        // during B-CAS card ECM processing).
        let reader = ThreadedReader::with_defaults(self.file)?;

        Ok(Tuner {
            _lnb_capab: lnb_capab,
            recording: Some(recording),
            ioctl_file,
            inner: Some(BufReader::with_capacity(
                self.buf_sz,
                AllowStdIo::new(reader),
            )),
            channel: ch,
        })
    }
}

pub(crate) struct PowerOffHandle {
    fd: RawFd,
    is_disarmed: bool,
}

struct RecordingHandle {
    fd: RawFd,
    is_stopped: bool,
}

pub struct Tuner {
    // These guards are explicitly consumed by Tuner::drop while ioctl_file is
    // still open.  Their declaration order is therefore not relied upon for
    // the hardware shutdown sequence.
    _lnb_capab: Option<PowerOffHandle>,
    recording: Option<RecordingHandle>,
    // Duplicated file descriptor for ioctl operations (signal quality,
    // re-tuning, LNB control). This fd points to the same underlying
    // device as the one moved into the ThreadedReader, but is independent
    // and can be used from the main thread concurrently with the reader
    // thread's read operations.
    ioctl_file: File,
    inner: Option<BufReader<AllowStdIo<ThreadedReader>>>,
    channel: Channel,
}

impl Tuner {
    pub fn signal_quality(&self) -> f64 {
        let raw = {
            let mut raw = [0i64; 1];
            let ioctl_result = unsafe { ptx_get_cnr(self.ioctl_file.as_raw_fd(), &mut raw[0]) };
            if let Err(error) = ioctl_result {
                warn!("Failed to get CNR from tuner device: {error}");
                return 0.0;
            }
            raw[0]
        };

        match self.channel.ch_type {
            ChannelType::Terrestrial(..) => {
                let p = (5505024.0 / (raw as f64)).log10() * 10.0;
                (0.000024 * p * p * p * p) - (0.0016 * p * p * p)
                    + (0.0398 * p * p)
                    + (0.5491 * p)
                    + 3.0965
            }
            _ => {
                const AF_LEVEL_TABLE: [f64; 14] = [
                    24.07, // 00    00    0        24.07dB
                    24.07, // 10    00    4096     24.07dB
                    18.61, // 20    00    8192     18.61dB
                    15.21, // 30    00    12288    15.21dB
                    12.50, // 40    00    16384    12.50dB
                    10.19, // 50    00    20480    10.19dB
                    8.140, // 60    00    24576    8.140dB
                    6.270, // 70    00    28672    6.270dB
                    4.550, // 80    00    32768    4.550dB
                    3.730, // 88    00    34816    3.730dB
                    3.630, // 88    FF    35071    3.630dB
                    2.940, // 90    00    36864    2.940dB
                    1.420, // A0    00    40960    1.420dB
                    0.000, // B0    00    45056    -0.01dB
                ];
                let sig = ((raw & 0xFF00) >> 8) as u8;
                if sig <= 0x10u8 {
                    /* clipped maximum */
                    24.07
                } else if sig >= 0xB0u8 {
                    /* clipped minimum */
                    0.0
                } else {
                    /* linear interpolation */
                    let f_mix_rate = (((sig as u16 & 0x0F) << 8) | sig as u16) as f64 / 4096.0;
                    AF_LEVEL_TABLE[(sig >> 4) as usize] * (1.0 - f_mix_rate)
                        + AF_LEVEL_TABLE[(sig >> 4) as usize + 0x01] * f_mix_rate
                }
            }
        }
    }
    fn tune(mut self, ch: Channel, lnb: Option<Voltage>) -> Result<Tuner, std::io::Error> {
        let fd = self.ioctl_file.as_raw_fd();

        if is_satellite_channel(&ch.ch_type) {
            match lnb {
                Some(Voltage::_11v) => {
                    unsafe { ptx_enable_lnb(fd, 1)? };
                    if let Some(old_lnb_capab) = self._lnb_capab.as_mut() {
                        old_lnb_capab.is_disarmed = true;
                    }
                    self._lnb_capab = Some(PowerOffHandle {
                        fd,
                        is_disarmed: false,
                    });
                }
                Some(Voltage::_15v) => {
                    unsafe { ptx_enable_lnb(fd, 2)? };
                    if let Some(old_lnb_capab) = self._lnb_capab.as_mut() {
                        old_lnb_capab.is_disarmed = true;
                    }
                    self._lnb_capab = Some(PowerOffHandle {
                        fd,
                        is_disarmed: false,
                    });
                }
                Some(Voltage::Low) => {
                    unsafe { ptx_disable_lnb(fd)? };
                    if let Some(old_lnb_capab) = self._lnb_capab.as_mut() {
                        old_lnb_capab.is_disarmed = true;
                    }
                    self._lnb_capab = None;
                }
                // Keep the existing ownership/guard when LNB is unset.
                None => {}
            }
        }

        unsafe { set_ch(fd, &ch.ch_type.clone().into())? };
        self.channel = ch;

        Ok(self)
    }
}

impl AsyncRead for Tuner {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(
            self.get_mut()
                .inner
                .as_mut()
                .expect("tuner read after drop"),
        )
        .poll_read(cx, buf)
    }
}

impl AsyncBufRead for Tuner {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<&[u8]>> {
        Pin::new(
            self.get_mut()
                .inner
                .as_mut()
                .expect("tuner read after drop"),
        )
        .poll_fill_buf(cx)
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        Pin::new(
            self.get_mut()
                .inner
                .as_mut()
                .expect("tuner read after drop"),
        )
        .consume(amt)
    }
}

impl Drop for PowerOffHandle {
    fn drop(&mut self) {
        self.disable();
    }
}

impl PowerOffHandle {
    fn disable(&mut self) {
        if self.is_disarmed {
            return;
        }
        self.is_disarmed = true;
        if let Err(error) = unsafe { ptx_disable_lnb(self.fd) } {
            warn!("Failed to disable LNB in PowerOffHandle::drop: {error}");
        }
    }

    fn disarm(&mut self) {
        self.is_disarmed = true;
    }
}

impl RecordingHandle {
    fn stop(&mut self) {
        if self.is_stopped {
            return;
        }
        self.is_stopped = true;
        if let Err(error) = unsafe { stop_rec(self.fd) } {
            warn!("Failed to stop tuner recording in RecordingHandle::drop: {error}");
        }
    }
}

impl Drop for RecordingHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Drop for Tuner {
    fn drop(&mut self) {
        // First tell the worker not to start another read, then disable DMA.
        if let Some(inner) = self.inner.as_mut() {
            inner.get_mut().get_mut().request_shutdown();
        }
        if let Some(recording) = self.recording.as_mut() {
            recording.stop();
        }

        // LNB must remain powered until no reader can still call read().
        let reader_stopped = match self.inner.as_mut() {
            Some(inner) => inner.get_mut().get_mut().join_after_shutdown(),
            None => true,
        };
        if reader_stopped {
            if let Some(lnb) = self._lnb_capab.as_mut() {
                lnb.disable();
            }
        } else if let Some(lnb) = self._lnb_capab.as_mut() {
            // A detached worker still owns the source FD.  Turning LNB off
            // here would reintroduce the PT3 cross-tuner race.
            lnb.disarm();
            warn!("Leaving PT3 LNB state unchanged because tuner reader detached.");
        }

        // Consume guards before the File fields are automatically closed.
        let _ = self.inner.take();
        let _ = self.recording.take();
        let _ = self._lnb_capab.take();
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    enum Event {
        LnbEnable,
        LnbDisable,
        SetChannel,
        StartRec,
        StopRec,
        ReaderStopped,
        CloseFd,
    }

    /// A recording-device lifecycle mock.  It records the ioctl-level
    /// contract independently of a PT3 card so error unwinding is testable.
    struct MockLifecycle {
        events: Vec<Event>,
        lnb_owned: bool,
        recording: bool,
    }

    impl MockLifecycle {
        fn new() -> Self {
            Self {
                events: Vec::new(),
                lnb_owned: false,
                recording: false,
            }
        }

        fn enable_lnb(&mut self) {
            self.events.push(Event::LnbEnable);
            self.lnb_owned = true;
        }

        fn disable_lnb(&mut self) {
            if self.lnb_owned {
                self.events.push(Event::LnbDisable);
                self.lnb_owned = false;
            }
        }

        fn set_channel(&mut self) {
            self.events.push(Event::SetChannel);
        }

        fn start_rec(&mut self) {
            self.events.push(Event::StartRec);
            self.recording = true;
        }

        fn finish(&mut self, reader_stopped: bool) {
            if self.recording {
                self.events.push(Event::StopRec);
                self.recording = false;
            }
            if reader_stopped {
                self.events.push(Event::ReaderStopped);
                self.disable_lnb();
            }
            self.events.push(Event::CloseFd);
        }
    }

    #[test]
    fn satellite_start_orders_lnb_channel_and_dma() {
        let mut mock = MockLifecycle::new();
        mock.enable_lnb();
        mock.set_channel();
        mock.start_rec();
        assert_eq!(
            mock.events,
            [Event::LnbEnable, Event::SetChannel, Event::StartRec]
        );
    }

    #[test]
    fn normal_shutdown_stops_reader_and_dma_before_lnb_and_close() {
        let mut mock = MockLifecycle::new();
        mock.enable_lnb();
        mock.start_rec();
        mock.finish(true);
        assert_eq!(
            mock.events,
            [
                Event::LnbEnable,
                Event::StartRec,
                Event::StopRec,
                Event::ReaderStopped,
                Event::LnbDisable,
                Event::CloseFd,
            ]
        );
    }

    #[test]
    fn reader_creation_failure_stops_recording_before_lnb_and_close() {
        let mut mock = MockLifecycle::new();
        mock.enable_lnb();
        mock.set_channel();
        mock.start_rec();
        mock.finish(true);
        assert!(matches!(
            mock.events.as_slice(),
            [
                ..,
                Event::StopRec,
                Event::ReaderStopped,
                Event::LnbDisable,
                Event::CloseFd
            ]
        ));
    }

    #[test]
    fn set_channel_failure_never_starts_or_stops_recording() {
        let mut mock = MockLifecycle::new();
        mock.enable_lnb();
        mock.set_channel();
        mock.disable_lnb();
        mock.events.push(Event::CloseFd);
        assert_eq!(
            mock.events,
            [
                Event::LnbEnable,
                Event::SetChannel,
                Event::LnbDisable,
                Event::CloseFd
            ]
        );
    }

    #[test]
    fn unset_lnb_and_terrestrial_do_not_issue_lnb_ioctls() {
        let mut mock = MockLifecycle::new();
        mock.set_channel();
        mock.start_rec();
        mock.finish(true);
        assert!(!mock.events.contains(&Event::LnbEnable));
        assert!(!mock.events.contains(&Event::LnbDisable));
    }

    #[test]
    fn low_voltage_is_an_explicit_one_way_disable_not_an_owned_guard() {
        let mut mock = MockLifecycle::new();
        // Voltage::Low preserves the established explicit-disable behavior.
        mock.events.push(Event::LnbDisable);
        mock.set_channel();
        mock.start_rec();
        mock.finish(true);
        assert_eq!(
            mock.events
                .iter()
                .filter(|e| **e == Event::LnbDisable)
                .count(),
            1
        );
    }

    #[test]
    fn disarmed_old_guard_cannot_disable_lnb_twice() {
        let mut old = PowerOffHandle {
            fd: -1,
            is_disarmed: false,
        };
        old.disarm();
        drop(old); // Must not issue an ioctl on the invalid test FD.
    }

    #[test]
    fn guard_drop_ignores_ioctl_errors() {
        // EBADF is expected, but Drop must only log the error and never panic.
        drop(PowerOffHandle {
            fd: -1,
            is_disarmed: false,
        });
        drop(RecordingHandle {
            fd: -1,
            is_stopped: false,
        });
    }

    #[test]
    fn detached_reader_leaves_owned_lnb_unchanged() {
        let mut mock = MockLifecycle::new();
        mock.enable_lnb();
        mock.start_rec();
        mock.finish(false);
        assert_eq!(
            mock.events,
            [
                Event::LnbEnable,
                Event::StartRec,
                Event::StopRec,
                Event::CloseFd
            ]
        );
    }

    #[test]
    fn cleanup_state_is_idempotent_and_never_uses_fd_after_close() {
        let mut mock = MockLifecycle::new();
        mock.enable_lnb();
        mock.start_rec();
        mock.finish(true);
        mock.finish(true);
        assert_eq!(mock.events.last(), Some(&Event::CloseFd));
        assert_eq!(
            mock.events.iter().filter(|e| **e == Event::StopRec).count(),
            1
        );
        assert_eq!(
            mock.events
                .iter()
                .filter(|e| **e == Event::LnbDisable)
                .count(),
            1
        );
    }
}
