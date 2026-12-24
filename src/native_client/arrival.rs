//! Per-packet arrival times for one TCP connection.
//!
//! A `SO_TIMESTAMPNS` stamp read from the TCP socket itself is not enough: the
//! kernel merges packets that wait in the receive queue and keeps only the
//! newest time. A packet socket sees each one before that, stamped on arrival
//! whether or not this process is running. Only headers are captured. Needs
//! `CAP_NET_RAW`.
use std::collections::VecDeque;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU32, Ordering};

/// Enough for the largest IP and TCP headers.
const SNAPLEN: usize = 120;
/// One captured packet: the kernel's ring header plus `SNAPLEN` bytes.
const FRAME: usize = 256;
const BLOCK: usize = 64 * 1024;
const RING: usize = 8 * 1024 * 1024;

struct Segment {
    local_port: u16,
    peer_port: u16,
    seq: u32,
    syn: bool,
    len: usize,
}

fn parse(packet: &[u8]) -> Option<Segment> {
    let be16 = |at: usize| Some(u16::from_be_bytes([*packet.get(at)?, *packet.get(at + 1)?]));
    let (tcp, tcp_len) = match packet.first()? >> 4 {
        4 if *packet.get(9)? == 6 => {
            let header = usize::from(packet[0] & 15) * 4;
            (header, usize::from(be16(2)?).checked_sub(header)?)
        }
        6 if *packet.get(6)? == 6 => (40, usize::from(be16(4)?)),
        _ => return None,
    };
    let word = packet.get(tcp + 4..tcp + 8)?;
    Some(Segment {
        peer_port: be16(tcp)?,
        local_port: be16(tcp + 2)?,
        seq: u32::from_be_bytes(word.try_into().ok()?),
        syn: packet.get(tcp + 13)? & 2 != 0,
        len: tcp_len.checked_sub(usize::from(packet.get(tcp + 12)? >> 4) * 4)?,
    })
}

/// Arrival times of one connection's received bytes, by stream offset.
#[derive(Default)]
struct Timeline {
    /// Sequence number of stream offset 0, and the end offset seen so far.
    base: Option<u32>,
    end: u64,
    /// Everything before this offset has been asked for already.
    read: u64,
    /// `(start, end, arrival)` stream ranges in order, without overlap.
    ranges: VecDeque<(u64, u64, i64)>,
}

impl Timeline {
    fn add(&mut self, segment: &Segment, at: i64) {
        if segment.syn {
            self.base = Some(segment.seq.wrapping_add(1));
            return;
        }
        let Some(base) = self.base else { return };
        // Distance from the last known end, signed, so sequence wrap is harmless.
        let expected = base.wrapping_add(self.end as u32);
        let start = self.end as i64 + i64::from(segment.seq.wrapping_sub(expected) as i32);
        let end = start + segment.len as i64;
        if end > self.read as i64 {
            self.fill(start.max(self.read as i64) as u64, end as u64, at);
        }
    }

    /// Record the parts of `start..end` not seen before. TCP holds back what lies
    /// beyond a gap until it is filled, so data already seen there arrives now.
    fn fill(&mut self, start: u64, end: u64, at: i64) {
        let mut from = start;
        let mut index = self.ranges.partition_point(|range| range.1 <= start);
        let mut first_new = None;
        while from < end {
            match self.ranges.get(index) {
                Some(&(seen_from, seen_to, _)) if seen_from <= from => from = seen_to,
                next => {
                    let to = next.map_or(end, |range| range.0.min(end));
                    self.ranges.insert(index, (from, to, at));
                    first_new.get_or_insert(index);
                    from = to;
                }
            }
            index += 1;
        }
        if let Some(first_new) = first_new {
            for range in self.ranges.range_mut(first_new..) {
                range.2 = at;
            }
        }
        self.end = self.end.max(end);
    }

    /// When the stream up to offset `end` had arrived, or `None` if the packet
    /// holding the byte before it was not captured. Offsets must not decrease
    /// between calls.
    fn arrival_at(&mut self, end: u64) -> Option<i64> {
        self.read = end;
        while self.ranges.front().is_some_and(|range| range.1 < end) {
            self.ranges.pop_front();
        }
        let &(start, _, at) = self.ranges.front()?;
        (start < end).then_some(at)
    }
}

/// A packet socket whose captures land in memory shared with the kernel, so
/// what it can hold does not depend on `net.core.rmem_max`. When the ring is
/// full the kernel drops further captures; those messages have no arrival time.
struct Ring {
    fd: OwnedFd,
    memory: NonNull<u8>,
    next: usize,
}

impl Ring {
    fn open() -> std::io::Result<Self> {
        let kind = libc::SOCK_DGRAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC;
        // Protocol 0 captures nothing until bind(), after the ring is ready.
        let raw = unsafe { libc::socket(libc::AF_PACKET, kind, 0) };
        if raw < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        attach(&fd, &mut [LOAD_TYPE, skip_if(4, 1, 0), accept(), REJECT])?;
        let version = libc::tpacket_versions::TPACKET_V2 as libc::c_int;
        set(&fd, libc::SOL_PACKET, libc::PACKET_VERSION, &version)?;
        let request = libc::tpacket_req {
            tp_block_size: BLOCK as u32,
            tp_block_nr: (RING / BLOCK) as u32,
            tp_frame_size: FRAME as u32,
            tp_frame_nr: (RING / FRAME) as u32,
        };
        set(&fd, libc::SOL_PACKET, libc::PACKET_RX_RING, &request)?;
        let memory = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                RING,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if memory == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error());
        }
        let memory = NonNull::new(memory.cast()).expect("mmap returned null");
        let ring = Self {
            fd,
            memory,
            next: 0,
        };
        let mut address: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
        address.sll_family = libc::AF_PACKET as u16;
        address.sll_protocol = (libc::ETH_P_ALL as u16).to_be();
        let bound = unsafe {
            libc::bind(
                ring.fd.as_raw_fd(),
                std::ptr::from_ref(&address).cast(),
                std::mem::size_of_val(&address) as libc::socklen_t,
            )
        };
        if bound < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(ring)
    }

    /// Capture only this connection from now on.
    fn only(&self, local: u16, peer: u16) -> std::io::Result<()> {
        let ports = u32::from(peer) << 16 | u32::from(local);
        attach(
            &self.fd,
            &mut [
                LOAD_TYPE,
                skip_if(4, 9, 0),
                stmt(0x30, 0), // A = version and header length
                stmt(0x74, 4), // A >>= 4
                skip_if(4, 0, 3),
                stmt(0xb1, 0), // X = IPv4 header length
                stmt(0x40, 0), // A = both ports
                stmt(0x05, 1), // over the IPv6 load
                stmt(0x20, 40),
                skip_if(ports, 0, 1),
                accept(),
                REJECT,
            ],
        )
    }

    fn pop(&mut self) -> Option<(Option<Segment>, i64)> {
        // SAFETY: `next` stays below RING / FRAME, and the kernel leaves a frame
        // alone from setting TP_STATUS_USER until it is handed back below.
        unsafe {
            let frame = self.memory.as_ptr().add(self.next * FRAME);
            let status = &*frame.cast::<AtomicU32>();
            if status.load(Ordering::Acquire) & libc::TP_STATUS_USER == 0 {
                return None;
            }
            let header = std::ptr::read(frame.cast::<libc::tpacket2_hdr>());
            let start = usize::from(header.tp_net).min(FRAME);
            let len = (header.tp_snaplen as usize).min(FRAME - start);
            let segment = parse(std::slice::from_raw_parts(frame.add(start), len));
            status.store(libc::TP_STATUS_KERNEL, Ordering::Release);
            self.next = (self.next + 1) % (RING / FRAME);
            let at = i64::from(header.tp_sec) * 1_000_000_000 + i64::from(header.tp_nsec);
            Some((segment, at))
        }
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        unsafe { libc::munmap(self.memory.as_ptr().cast(), RING) };
    }
}

pub(super) struct ArrivalTap {
    ring: Ring,
    ports: Option<(u16, u16)>,
    timeline: Timeline,
}

impl ArrivalTap {
    /// Open before connecting: the SYN-ACK anchors sequence numbers to offsets.
    pub(super) fn open() -> std::io::Result<Self> {
        Ok(Self {
            ring: Ring::open()?,
            ports: None,
            timeline: Timeline::default(),
        })
    }

    pub(super) fn bind_ports(&mut self, local: u16, peer: u16) -> std::io::Result<()> {
        self.ports = Some((local, peer));
        self.ring.only(local, peer)?;
        self.poll();
        Ok(())
    }

    /// Take every packet the kernel has captured so far.
    pub(super) fn poll(&mut self) {
        while let Some((segment, at)) = self.ring.pop() {
            if let Some(segment) = segment {
                // Packets of other connections can precede the port filter.
                if self.ports == Some((segment.local_port, segment.peer_port)) {
                    self.timeline.add(&segment, at);
                }
            }
        }
    }

    pub(super) fn arrival_at(&mut self, end: u64) -> Option<i64> {
        self.timeline.arrival_at(end)
    }
}

const fn stmt(code: u16, k: u32) -> libc::sock_filter {
    libc::sock_filter {
        code,
        jt: 0,
        jf: 0,
        k,
    }
}

const fn skip_if(equals: u32, jt: u8, jf: u8) -> libc::sock_filter {
    libc::sock_filter {
        code: 0x15,
        jt,
        jf,
        k: equals,
    }
}

const fn accept() -> libc::sock_filter {
    stmt(0x06, SNAPLEN as u32)
}

const REJECT: libc::sock_filter = stmt(0x06, 0);
/// Packet type (SKF_AD_OFF + SKF_AD_PKTTYPE); 4 is this host's own output.
const LOAD_TYPE: libc::sock_filter = stmt(0x28, (-0x1000i32 + 4) as u32);

fn attach(fd: &OwnedFd, program: &mut [libc::sock_filter]) -> std::io::Result<()> {
    let filter = libc::sock_fprog {
        len: program.len() as u16,
        filter: program.as_mut_ptr(),
    };
    set(fd, libc::SOL_SOCKET, libc::SO_ATTACH_FILTER, &filter)
}

fn set<T>(fd: &OwnedFd, level: i32, name: i32, value: &T) -> std::io::Result<()> {
    let result = unsafe {
        libc::setsockopt(
            fd.as_raw_fd(),
            level,
            name,
            std::ptr::from_ref(value).cast(),
            std::mem::size_of::<T>() as libc::socklen_t,
        )
    };
    if result < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Which arrival time belongs to each stretch of plaintext not yet delivered.
#[derive(Default)]
pub(super) struct Pending {
    delivered: u64,
    /// `(end, arrival)` of each stretch, by plaintext offset.
    ends: VecDeque<(u64, Option<i64>)>,
}

impl Pending {
    /// The undelivered plaintext grew to `len` bytes; the new ones arrived `at`.
    pub(super) fn grew_to(&mut self, len: usize, at: Option<i64>) {
        self.ends.push_back((self.delivered + len as u64, at));
    }

    /// Deliver the next `len` bytes, returning the arrival of the last one.
    pub(super) fn deliver(&mut self, len: usize) -> Option<i64> {
        self.delivered += len as u64;
        while self.ends.front().is_some_and(|end| end.0 < self.delivered) {
            self.ends.pop_front();
        }
        self.ends.front()?.1
    }
}

/// Everything needed to stamp one connection's messages.
pub(super) struct Arrivals {
    pub(super) tap: ArrivalTap,
    pub(super) records: Records,
    pub(super) pending: Pending,
    /// Arrival of the TLS record being decrypted.
    pub(super) record: Option<i64>,
}

impl Arrivals {
    pub(super) fn open() -> std::io::Result<Self> {
        Ok(Self {
            tap: ArrivalTap::open()?,
            records: Records::default(),
            pending: Pending::default(),
            record: None,
        })
    }
}

/// Splits a TLS byte stream at record ends.
#[derive(Default)]
pub(super) struct Records {
    pub(super) offset: u64,
    header: Vec<u8>,
    remaining: usize,
}

impl Records {
    /// Length of the prefix of `data` up to and including the next record end,
    /// and whether it reaches one.
    pub(super) fn next(&mut self, data: &[u8]) -> (usize, bool) {
        let mut used = 0;
        if self.remaining == 0 {
            used = (5 - self.header.len()).min(data.len());
            self.header.extend_from_slice(&data[..used]);
            if self.header.len() < 5 {
                self.offset += used as u64;
                return (used, false);
            }
            self.remaining = usize::from(u16::from_be_bytes([self.header[3], self.header[4]]));
            self.header.clear();
        }
        let body = self.remaining.min(data.len() - used);
        self.remaining -= body;
        used += body;
        self.offset += used as u64;
        (used, self.remaining == 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segment(seq: u32, len: usize) -> Segment {
        Segment {
            local_port: 1,
            peer_port: 2,
            seq,
            syn: false,
            len,
        }
    }

    fn timeline(first: u32) -> Timeline {
        Timeline {
            base: Some(first),
            ..Timeline::default()
        }
    }

    #[test]
    fn a_message_takes_the_time_of_the_packet_that_completed_it() {
        // Starts just below the sequence wrap.
        let first = u32::MAX - 4;
        let mut t = timeline(first);
        t.add(&segment(first, 10), 100);
        t.add(&segment(first.wrapping_add(10), 10), 200);
        assert_eq!(t.arrival_at(4), Some(100));
        assert_eq!(t.arrival_at(10), Some(100));
        assert_eq!(t.arrival_at(11), Some(200));
        assert_eq!(t.arrival_at(20), Some(200));
    }

    #[test]
    fn a_missed_packet_has_no_time_and_later_ones_keep_theirs() {
        let mut t = timeline(0);
        t.add(&segment(0, 10), 100);
        t.add(&segment(20, 10), 300);
        assert_eq!(t.arrival_at(10), Some(100));
        assert_eq!(t.arrival_at(20), None);
        assert_eq!(t.arrival_at(30), Some(300));
    }

    #[test]
    fn data_behind_a_lost_packet_arrives_when_the_gap_is_filled() {
        let mut t = timeline(0);
        t.add(&segment(0, 10), 100);
        t.add(&segment(20, 10), 200);
        t.add(&segment(40, 10), 300);
        t.add(&segment(10, 10), 400);
        t.add(&segment(50, 10), 500);
        // One packet that overlaps known bytes on both sides of the last gap.
        t.add(&segment(25, 20), 600);
        assert_eq!(t.arrival_at(5), Some(100));
        assert_eq!(t.arrival_at(20), Some(400));
        assert_eq!(t.arrival_at(30), Some(400));
        assert_eq!(t.arrival_at(35), Some(600));
        assert_eq!(t.arrival_at(60), Some(600));
    }

    #[test]
    fn a_late_copy_of_data_already_read_changes_nothing() {
        let mut t = timeline(0);
        // The packet for bytes 0..10 was not captured.
        t.add(&segment(10, 10), 200);
        assert_eq!(t.arrival_at(10), None);
        t.add(&segment(0, 10), 900);
        assert_eq!(t.arrival_at(20), Some(200));
    }

    #[test]
    fn a_retransmission_does_not_replace_the_first_arrival() {
        let mut t = timeline(0);
        t.add(&segment(0, 10), 100);
        t.add(&segment(0, 10), 500);
        t.add(&segment(5, 10), 600);
        assert_eq!(t.arrival_at(10), Some(100));
        assert_eq!(t.arrival_at(15), Some(600));
    }

    #[test]
    fn a_connection_whose_start_was_missed_has_no_times() {
        let mut t = Timeline::default();
        t.add(&segment(0, 10), 100);
        assert_eq!(t.arrival_at(10), None);
    }

    #[test]
    fn records_end_at_the_same_offsets_however_the_stream_is_split() {
        let mut stream = Vec::new();
        let mut expected = Vec::new();
        for len in [0u16, 1, 300, 7] {
            stream.extend_from_slice(&[23, 3, 3]);
            stream.extend_from_slice(&len.to_be_bytes());
            stream.resize(stream.len() + usize::from(len), 0);
            expected.push(stream.len() as u64);
        }
        for chunk in 1..stream.len() {
            let mut records = Records::default();
            let mut ends = Vec::new();
            for mut data in stream.chunks(chunk) {
                while !data.is_empty() {
                    let (used, complete) = records.next(data);
                    if complete {
                        ends.push(records.offset);
                    }
                    data = &data[used..];
                }
            }
            assert_eq!(ends, expected, "chunk size {chunk}");
        }
    }
}
