use std::net::Ipv4Addr;
use structopt::StructOpt;

#[derive(StructOpt, Debug)]
#[structopt(name = "Node", version = "2.0")]
struct Opt {
    /// Tracker address
    tracker_address: Ipv4Addr,
    /// Tracker port
    tracker_port: u16,
}

fn main() {
    let opt = Opt::from_args();
    let mut node = node::Node::new((opt.tracker_address, opt.tracker_port).into());
    node.run();
}

#[allow(dead_code)]
mod node {
    use ou2::pdu::*;
    use ou2::socket_wrapper::*;

    use mio::net::{TcpListener, TcpStream, UdpSocket};
    use mio::{Events, Interest, Poll, Token};
    use std::fmt;
    use std::io::ErrorKind;
    use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, SocketAddrV4};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use State::*;

    const UDP: Token = Token(0);
    const SUCCESSOR: Token = Token(1);
    const PREDECESSOR: Token = Token(2);
    const LISTENER: Token = Token(3);

    const POLL_INTERVAL: Duration = Duration::from_millis(500);
    const ALIVE_INTERVAL: Duration = Duration::from_secs(10);
    const JOIN_TIMEOUT: Duration = Duration::from_secs(10);
    const CLOSE_TIMEOUT: Duration = Duration::from_secs(3);

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Source {
        Udp(SocketAddr),
        Predecessor,
        Successor,
    }

    impl fmt::Display for Source {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                Source::Udp(addr) => write!(f, "UDP {}", addr),
                Source::Predecessor => write!(f, "predecessor"),
                Source::Successor => write!(f, "successor"),
            }
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum State {
        Q1,
        Q2,
        Q3,
        Q4,
        Q5,
        Q6,
        Q7,
        Q8,
        Q10,
        Q11,
        Q12,
        Q13,
        Q14,
        Q15,
        Q16,
        Q17,
        Q18,
    }

    struct Link {
        stream: TcpStream,
        wrapper: TcpWrapper,
        closed: bool,
        addr: SocketAddr,
    }

    impl Link {
        fn new(stream: TcpStream, addr: SocketAddr) -> Self {
            Link {
                stream,
                wrapper: TcpWrapper::new(),
                closed: false,
                addr,
            }
        }

        fn send(&mut self, pdu: PDU) {
            self.wrapper.send(&mut self.stream, pdu);
        }

        fn read(&mut self) {
            if !self.closed && self.wrapper.try_read(&mut self.stream) {
                self.closed = true;
            }
        }
    }

    pub struct Node {
        state: State,
        running: bool,
        own_address: Option<Ipv4Addr>,
        values: Vec<Entry>,
        hash_range: (u8, u8),
        last_alive: Option<Instant>,
        last_pdu: Option<PDU>,
        last_source: Option<Source>,
        should_close: Arc<AtomicBool>,
        shutdown_deferred: bool,
        tracker_addr: SocketAddr,
        poll: Poll,
        events: Events,
        // A: UDP, for the tracker and for agents outside the network.
        udp_wrapper: UdpWrapper,
        udp_socket: UdpSocket,
        // B: TCP connection to the successor.
        successor: Option<Link>,
        // C: TCP listening socket for accepting a new predecessor.
        listen_socket: TcpListener,
        expect_predecessor: bool,
        // D: TCP connection to the predecessor.
        predecessor: Option<Link>,
    }

    impl Node {
        pub fn new(tracker_addr: SocketAddr) -> Self {
            let should_close = Arc::new(AtomicBool::new(false));
            let sc = should_close.clone();
            ctrlc::set_handler(move || {
                if sc.swap(true, Ordering::SeqCst) {
                    println!("Second Ctrl-C: quitting without leaving the network.");
                    std::process::exit(1);
                }
                println!("Ctrl-C: leaving the network (press Ctrl-C again to quit at once).");
            })
            .expect("Error setting sigint handler");

            let poll = Poll::new().unwrap();
            let mut udp_socket = UdpSocket::bind("0.0.0.0:0".parse().unwrap()).unwrap();
            let mut listen_socket = TcpListener::bind("0.0.0.0:0".parse().unwrap()).unwrap();
            poll.registry()
                .register(&mut udp_socket, UDP, Interest::READABLE)
                .unwrap();
            poll.registry()
                .register(&mut listen_socket, LISTENER, Interest::READABLE)
                .unwrap();

            let n = Node {
                state: Q1,
                running: true,
                own_address: None,
                values: Vec::new(),
                hash_range: (0, 0),
                last_alive: None,
                last_pdu: None,
                last_source: None,
                should_close,
                shutdown_deferred: false,
                tracker_addr,
                poll,
                events: Events::with_capacity(16),
                udp_wrapper: UdpWrapper::new(),
                udp_socket,
                successor: None,
                listen_socket,
                expect_predecessor: false,
                predecessor: None,
            };
            println!(
                "Node listening on UDP {:?}, accepts TCP connections on {:?}",
                n.udp_socket.local_addr().unwrap(),
                n.listen_socket.local_addr().unwrap(),
            );

            n
        }

        pub fn run(&mut self) {
            println!("[*] --> Q1");
            while self.running {
                match self.state {
                    Q1 => self.q1(),
                    Q2 => self.q2(),
                    Q3 => self.q3(),
                    Q4 => self.q4(),
                    Q5 => self.q5(),
                    Q6 => self.q6(),
                    Q7 => self.q7(),
                    Q8 => self.q8(),
                    Q10 => self.q10(),
                    Q11 => self.q11(),
                    Q12 => self.q12(),
                    Q13 => self.q13(),
                    Q14 => self.q14(),
                    Q15 => self.q15(),
                    Q16 => self.q16(),
                    Q17 => self.q17(),
                    Q18 => self.q18(),
                }
            }
        }

        /// State transition
        fn goto(&mut self, to: State, trigger: impl fmt::Display) {
            let trigger = trigger.to_string();
            if trigger.is_empty() {
                println!("{:?} --> {:?}", self.state, to);
            } else {
                println!("{:?} --{}--> {:?}", self.state, trigger, to);
            }
            self.state = to;
        }
    }

    #[derive(Debug)]
    struct Entry {
        ssn: String,
        name: String,
        email: String,
    }

    impl Entry {
        pub fn new(ssn: String, name: String, email: String) -> Self {
            Entry { ssn, name, email }
        }

        pub fn hash(&self) -> u8 {
            return Entry::hash_ssn(&self.ssn);
        }

        pub fn hash_ssn(ssn: &String) -> u8 {
            let mut hash: u32 = 5381;
            for c in ssn.chars() {
                let (h, _) = (hash << 5)
                    .overflowing_add(hash)
                    .0
                    .overflowing_add(c as u32);
                hash = h;
            }

            (hash % 256) as u8
        }
    }

    #[test]
    fn test_hash() {
        let ssn = String::from("aaaaabbbbbcc");
        assert_eq!(Entry::hash_ssn(&ssn), 26);
    }

    /// States
    impl Node {
        fn q1(&mut self) {
            println!("    Node started, sending STUN_LOOKUP to tracker");
            self.send_udp(StunLookupPdu::new().into(), self.tracker_addr);
            self.goto(Q2, "");
        }

        fn q2(&mut self) {
            match self.await_udp() {
                (PDU::StunResponse(pdu), _) => {
                    self.own_address = Some(pdu.address.into());
                    println!("    My address is {}", self.own_address.unwrap());
                    self.goto(Q3, "STUN_RESPONSE");
                }
                (pdu, from) => panic!("Q2: expected STUN_RESPONSE, got {:?} from {}", pdu, from),
            }
        }

        fn q3(&mut self) {
            self.send_udp(NetGetNodePdu::new().into(), self.tracker_addr);
            match self.await_udp() {
                (PDU::NetGetNodeResponse(pdu), _) => {
                    if pdu.address == 0 && pdu.port == 0 {
                        println!("    I am the first node to join the network");
                        self.goto(Q4, "NET_GET_NODE_RESPONSE (empty)");
                    } else {
                        self.last_pdu = Some(pdu.into());
                        self.goto(Q7, "NET_GET_NODE_RESPONSE (not empty)");
                    }
                }
                (pdu, from) => panic!(
                    "Q3: expected NET_GET_NODE_RESPONSE, got {:?} from {}",
                    pdu, from
                ),
            }
        }

        fn q4(&mut self) {
            self.set_range(0, 255);
            self.goto(Q6, "");
        }

        fn q5(&mut self) {
            let join = match self.last_pdu.take() {
                Some(PDU::NetJoin(pdu)) => pdu,
                _ => panic!("Invalid state change, last_pdu is not NetJoin"),
            };

            let prospect = join.get_src_socket_addr();
            let link = self.connect(prospect);
            self.replace_successor(Some(link));

            let (mins, maxs) = self.split_range();
            let me = self.own_listen_addr();
            self.send_tcp(
                true,
                NetJoinResponsePdu::new(u32::from(*me.ip()), me.port(), mins, maxs).into(),
            );
            self.transfer(true, mins, maxs);

            println!("    Waiting for the prospect to connect as my predecessor");
            self.expect_predecessor = true;
            self.goto(Q6, "");
        }

        fn q6(&mut self) {
            self.send_alive();
            self.accept_expected_predecessor();

            self.process_queued();
            if self.state != Q6 {
                return;
            }
            self.drop_closed_links();

            if self.should_close.load(Ordering::SeqCst) {
                if self.expect_predecessor {
                    if !self.shutdown_deferred {
                        println!("    Shutdown requested: waiting for the new predecessor first");
                        self.shutdown_deferred = true;
                    }
                } else {
                    // Handle everything already received before leaving.
                    self.read_all(Duration::ZERO);
                    if !self.has_queued() {
                        self.goto(Q10, "shutdown requested (SIGINT)");
                    }
                    return;
                }
            }

            self.read_all(POLL_INTERVAL);
        }

        fn q7(&mut self) {
            let entry = match self.last_pdu.take() {
                Some(PDU::NetGetNodeResponse(pdu)) => pdu.get_addr(),
                _ => panic!("Invalid state change, last_pdu is not NetGetNodeResponse"),
            };

            let me = self.own_listen_addr();
            println!("    I am not the first node, sending NET_JOIN to {}", entry);
            self.send_udp(
                NetJoinPdu::new(u32::from(*me.ip()), me.port(), 0, 0, 0).into(),
                entry,
            );

            let deadline = Instant::now() + JOIN_TIMEOUT;
            loop {
                match self.listen_socket.accept() {
                    Ok((stream, addr)) => {
                        println!("    Accepted predecessor {}", addr);
                        self.replace_predecessor(Some(Link::new(stream, addr)));
                        break;
                    }
                    Err(ref e) if e.kind() == ErrorKind::WouldBlock => {}
                    Err(e) => panic!("Failed to accept connection: {}", e),
                }
                if Instant::now() >= deadline {
                    println!(
                        "    No predecessor connected within {:?}, asking the tracker again",
                        JOIN_TIMEOUT
                    );
                    self.goto(Q3, "timeout");
                    return;
                }
                self.read_all(POLL_INTERVAL);
            }

            match self.await_link(false) {
                PDU::NetJoinResponse(pdu) => {
                    self.last_pdu = Some(pdu.into());
                    self.goto(Q8, "NET_JOIN_RESPONSE");
                }
                pdu => panic!(
                    "Q7: expected NET_JOIN_RESPONSE, got {:?} from predecessor",
                    pdu
                ),
            }
        }

        fn q8(&mut self) {
            let response = match self.last_pdu.take() {
                Some(PDU::NetJoinResponse(pdu)) => pdu,
                _ => panic!("Invalid state change, last_pdu is not NetJoinResponse"),
            };

            self.set_range(response.range_start, response.range_end);
            let next = response.get_next_addr();
            let link = self.connect(next);
            self.replace_successor(Some(link));
            self.goto(Q6, "");
        }

        fn q10(&mut self) {
            if self.successor.is_none() {
                println!("    I am the last node, bye!");
                println!("Q10 --node is not connected--> [*]");
                self.running = false;
                return;
            }

            self.goto(Q11, "node is connected");
        }

        fn q11(&mut self) {
            let (min, max) = self.hash_range;
            let to_successor = min == 0;
            let target = if to_successor {
                Source::Successor
            } else {
                Source::Predecessor
            };
            self.send_tcp(to_successor, NetNewRangePdu::new(min, max).into());

            loop {
                while let Some((pdu, src)) = self.next_queued() {
                    match pdu {
                        PDU::NetNewRangeResponse(_) if src == target => {
                            self.goto(Q18, format!("NET_NEW_RANGE_RESPONSE ({})", src));
                            return;
                        }
                        PDU::ValInsert(p) => self.handle_val_insert(p, src),
                        PDU::ValRemove(p) => self.handle_val_remove(p, src),
                        PDU::ValLookup(p) => self.handle_val_lookup(p, src),
                        pdu => println!("    Ignoring {:?} ({}) while leaving", pdu, src),
                    }
                }
                if self.link(to_successor).closed {
                    panic!(
                        "{} closed the connection before NET_NEW_RANGE_RESPONSE",
                        target
                    );
                }
                self.read_all(POLL_INTERVAL);
            }
        }

        fn q12(&mut self) {
            let mut join = match self.last_pdu.take() {
                Some(PDU::NetJoin(pdu)) => pdu,
                _ => panic!("Invalid state change, last_pdu is not NetJoin"),
            };
            let source = self.last_source.take();

            if self.successor.is_none() {
                self.last_pdu = Some(join.into());
                self.goto(Q5, "node not connected");
                return;
            }

            let me = self.own_listen_addr();
            if let Some(Source::Udp(_)) = source {
                let (min, max) = self.hash_range;
                join.max_span = max - min;
                join.max_address = u32::from(*me.ip());
                join.max_port = me.port();
                println!(
                    "    Entry point: MAX_* set to myself (span {})",
                    join.max_span
                );
                self.last_pdu = Some(join.into());
                self.goto(Q14, "node ≠ max_node");
            } else if join.get_max_socket_addr() == SocketAddr::V4(me) {
                println!(
                    "    I am the node with the largest span ({})",
                    join.max_span
                );
                self.last_pdu = Some(join.into());
                self.goto(Q13, "node = max_node");
            } else {
                self.last_pdu = Some(join.into());
                self.goto(Q14, "node ≠ max_node");
            }
        }

        fn q13(&mut self) {
            let join = match self.last_pdu.take() {
                Some(PDU::NetJoin(pdu)) => pdu,
                _ => panic!("Invalid state change, last_pdu is not NetJoin"),
            };
            let prospect = join.get_src_socket_addr();

            let (min, max) = self.hash_range;
            if min == max {
                println!(
                    "    My span is 0: the network is full (256 nodes), dropping NET_JOIN from {}",
                    prospect
                );
                self.goto(Q6, "network full");
                return;
            }

            let old_successor = match self.successor.as_ref().map(|l| l.addr) {
                Some(SocketAddr::V4(addr)) => addr,
                _ => panic!("Successor is not set or not IPv4"),
            };

            self.send_tcp(true, NetCloseConnectionPdu::new().into());
            self.replace_successor(None);

            let link = self.connect(prospect);
            self.replace_successor(Some(link));

            let (mins, maxs) = self.split_range();
            self.send_tcp(
                true,
                NetJoinResponsePdu::new(
                    u32::from(*old_successor.ip()),
                    old_successor.port(),
                    mins,
                    maxs,
                )
                .into(),
            );
            self.transfer(true, mins, maxs);

            self.goto(Q6, "");
        }

        fn q14(&mut self) {
            let mut join = match self.last_pdu.take() {
                Some(PDU::NetJoin(pdu)) => pdu,
                _ => panic!("Invalid state change, last_pdu is not NetJoin"),
            };

            let (min, max) = self.hash_range;
            if max - min > join.max_span {
                let me = self.own_listen_addr();
                println!(
                    "    My span {} > MAX_SPAN {}: updating MAX_* to myself",
                    max - min,
                    join.max_span
                );
                join.max_span = max - min;
                join.max_address = u32::from(*me.ip());
                join.max_port = me.port();
            }

            self.send_tcp(true, join.into());
            self.goto(Q6, "");
        }

        fn q15(&mut self) {
            let new_range = match self.last_pdu.take() {
                Some(PDU::NetNewRange(pdu)) => pdu,
                _ => panic!("Invalid state change, last_pdu is not NetNewRange"),
            };
            let (min, max) = self.hash_range;

            match self.last_source.take() {
                Some(Source::Successor) => {
                    if max.checked_add(1) != Some(new_range.range_start) {
                        println!(
                            "    Warning: range ({}, {}) from successor does not follow mine ({}, {})",
                            new_range.range_start, new_range.range_end, min, max
                        );
                    }
                    self.set_range(min, new_range.range_end);
                    self.send_tcp(true, NetNewRangeResponsePdu::new().into());
                }
                Some(Source::Predecessor) => {
                    if min.checked_sub(1) != Some(new_range.range_end) {
                        println!(
                            "    Warning: range ({}, {}) from predecessor does not precede mine ({}, {})",
                            new_range.range_start, new_range.range_end, min, max
                        );
                    }
                    self.set_range(new_range.range_start, max);
                    self.send_tcp(false, NetNewRangeResponsePdu::new().into());
                }
                source => println!(
                    "    Ignoring NET_NEW_RANGE from {:?}: only a neighbour can hand over its range",
                    source
                ),
            }

            self.goto(Q6, "");
        }

        fn q16(&mut self) {
            let leaving = match self.last_pdu.take() {
                Some(PDU::NetLeaving(pdu)) => pdu,
                _ => panic!("Invalid state change, last_pdu is not NetLeaving"),
            };
            let next = leaving.get_new_addr();

            self.replace_successor(None);
            if next == SocketAddr::V4(self.own_listen_addr()) {
                println!("    NET_LEAVING points to myself: I am the last node");
            } else {
                let link = self.connect(next);
                self.replace_successor(Some(link));
            }

            self.goto(Q6, "");
        }

        fn q17(&mut self) {
            println!("    Disconnecting from predecessor");
            self.replace_predecessor(None);

            if self.hash_range == (0, 255) {
                println!("    I am the only node left");
            } else {
                println!("    Waiting for a new predecessor");
                self.expect_predecessor = true;
            }

            self.goto(Q6, "");
        }

        fn q18(&mut self) {
            self.read_all(Duration::ZERO);
            while let Some((pdu, src)) = self.next_queued() {
                match pdu {
                    PDU::ValInsert(p) => self.handle_val_insert(p, src),
                    PDU::ValRemove(p) => self.handle_val_remove(p, src),
                    PDU::ValLookup(p) => self.handle_val_lookup(p, src),
                    pdu => println!("    Ignoring {:?} ({}) while leaving", pdu, src),
                }
            }

            let (min, max) = self.hash_range;
            self.transfer(min == 0, min, max);

            let next = match self.successor.as_ref().map(|l| l.addr) {
                Some(SocketAddr::V4(addr)) => addr,
                _ => panic!("Successor is not set or not IPv4"),
            };
            self.send_tcp(true, NetCloseConnectionPdu::new().into());
            self.send_tcp(
                false,
                NetLeavingPdu::new(u32::from(*next.ip()), next.port()).into(),
            );

            for link in self.successor.iter_mut().chain(self.predecessor.iter_mut()) {
                let _ = link.stream.shutdown(Shutdown::Write);
            }
            let deadline = Instant::now() + CLOSE_TIMEOUT;
            while Instant::now() < deadline
                && !(self.successor.as_ref().map_or(true, |l| l.closed)
                    && self.predecessor.as_ref().map_or(true, |l| l.closed))
            {
                self.read_all(Duration::from_millis(100));
                while let Some((pdu, src)) = self.next_queued() {
                    println!("    Dropping {:?} ({}): arrived after leaving", pdu, src);
                }
            }

            println!("    Left the network, bye!");
            println!("Q18 --> [*]");
            self.running = false;
        }
    }

    /// PDU handling
    impl Node {
        fn process_queued(&mut self) {
            while self.state == Q6 {
                match self.next_queued() {
                    Some((pdu, src)) => self.handle_pdu(pdu, src),
                    None => return,
                }
            }
        }

        fn handle_pdu(&mut self, pdu: PDU, src: Source) {
            match pdu {
                PDU::NetJoin(p) => {
                    self.last_pdu = Some(p.into());
                    self.last_source = Some(src);
                    self.goto(Q12, format!("NET_JOIN ({})", src));
                }
                PDU::NetCloseConnection(_) => match src {
                    Source::Predecessor => self.goto(Q17, "NET_CLOSE_CONNECTION (predecessor)"),
                    _ => panic!(
                        "Got NET_CLOSE_CONNECTION from {}, expected it only from my predecessor",
                        src
                    ),
                },
                PDU::NetNewRange(p) => {
                    self.last_pdu = Some(p.into());
                    self.last_source = Some(src);
                    self.goto(Q15, format!("NET_NEW_RANGE ({})", src));
                }
                PDU::NetLeaving(p) => {
                    self.last_pdu = Some(p.into());
                    self.last_source = Some(src);
                    self.goto(Q16, format!("NET_LEAVING ({})", src));
                }
                // VAL_* is a self-loop on Q6: it never changes the state.
                PDU::ValInsert(p) => self.handle_val_insert(p, src),
                PDU::ValRemove(p) => self.handle_val_remove(p, src),
                PDU::ValLookup(p) => self.handle_val_lookup(p, src),
                pdu => println!("    Ignoring {:?} ({}): not expected in Q6", pdu, src),
            }
        }

        fn handle_val_insert(&mut self, pdu: ValInsertPdu, src: Source) {
            if !self.in_my_range(&pdu.ssn) {
                self.forward(pdu.into(), "VAL_INSERT", src);
                return;
            }
            let replaced = self.values.iter().any(|e| e.ssn == pdu.ssn);
            self.values.retain(|e| e.ssn != pdu.ssn);
            println!(
                "    VAL_INSERT {} ({}): {} ({} entries stored)",
                pdu.ssn,
                src,
                if replaced { "replaced" } else { "stored" },
                self.values.len() + 1
            );
            self.values.push(Entry::new(pdu.ssn, pdu.name, pdu.email));
        }

        fn handle_val_remove(&mut self, pdu: ValRemovePdu, src: Source) {
            if !self.in_my_range(&pdu.ssn) {
                self.forward(pdu.into(), "VAL_REMOVE", src);
                return;
            }
            let before = self.values.len();
            self.values.retain(|e| e.ssn != pdu.ssn);
            println!(
                "    VAL_REMOVE {} ({}): {}",
                pdu.ssn,
                src,
                if self.values.len() < before {
                    "removed"
                } else {
                    "not stored"
                }
            );
        }

        fn handle_val_lookup(&mut self, pdu: ValLookupPdu, src: Source) {
            if !self.in_my_range(&pdu.ssn) {
                self.forward(pdu.into(), "VAL_LOOKUP", src);
                return;
            }
            let reply_to = SocketAddr::new(
                IpAddr::V4(Ipv4Addr::from(pdu.sender_address)),
                pdu.sender_port,
            );
            let (response, result) = match self.values.iter().find(|e| e.ssn == pdu.ssn) {
                Some(e) => (
                    ValLookupResponsePdu::new(e.ssn.clone(), e.name.clone(), e.email.clone()),
                    "found",
                ),
                None => (ValLookupResponsePdu::not_found(), "not found"),
            };
            println!(
                "    VAL_LOOKUP {} ({}): {}, -> ValLookupResponse to {} (UDP)",
                pdu.ssn, src, result, reply_to
            );
            self.udp_wrapper
                .send(&mut self.udp_socket, response.into(), reply_to);
        }

        fn forward(&mut self, pdu: PDU, what: &str, src: Source) {
            if self.successor.is_none() {
                panic!(
                    "{} ({}) is outside my range {:?}, but I have no successor",
                    what, src, self.hash_range
                );
            }
            println!(
                "    {} ({}): not in my range, forwarded to successor",
                what, src
            );
            self.link(true).send(pdu);
        }
    }

    // Sockets and connections
    impl Node {
        fn read_all(&mut self, timeout: Duration) {
            if let Err(e) = self.poll.poll(&mut self.events, Some(timeout)) {
                if e.kind() != ErrorKind::Interrupted {
                    panic!("poll failed: {}", e);
                }
            }
            self.udp_wrapper.try_read(&mut self.udp_socket);
            if let Some(link) = self.successor.as_mut() {
                link.read();
            }
            if let Some(link) = self.predecessor.as_mut() {
                link.read();
            }
        }

        fn next_queued(&mut self) -> Option<(PDU, Source)> {
            if let Some(link) = self.predecessor.as_mut() {
                if let Some((pdu, _)) = link.wrapper.next_pdu() {
                    return Some((pdu, Source::Predecessor));
                }
            }
            if let Some(link) = self.successor.as_mut() {
                if let Some((pdu, _)) = link.wrapper.next_pdu() {
                    return Some((pdu, Source::Successor));
                }
            }
            self.udp_wrapper
                .next_pdu()
                .map(|(pdu, addr)| (pdu, Source::Udp(addr)))
        }

        fn has_queued(&self) -> bool {
            self.udp_wrapper.has_queued()
                || self
                    .successor
                    .as_ref()
                    .map_or(false, |l| l.wrapper.has_queued())
                || self
                    .predecessor
                    .as_ref()
                    .map_or(false, |l| l.wrapper.has_queued())
        }

        fn await_udp(&mut self) -> (PDU, SocketAddr) {
            loop {
                if let Some(message) = self.udp_wrapper.next_pdu() {
                    return message;
                }
                self.read_all(POLL_INTERVAL);
            }
        }

        fn await_link(&mut self, successor: bool) -> PDU {
            loop {
                let link = self.link(successor);
                if let Some((pdu, _)) = link.wrapper.next_pdu() {
                    return pdu;
                }
                if link.closed {
                    panic!(
                        "{} closed the connection while I was waiting for a PDU",
                        if successor {
                            "Successor"
                        } else {
                            "Predecessor"
                        }
                    );
                }
                self.read_all(POLL_INTERVAL);
            }
        }

        fn accept_expected_predecessor(&mut self) {
            if !self.expect_predecessor {
                return;
            }
            match self.listen_socket.accept() {
                Ok((stream, addr)) => {
                    println!("    Accepted new predecessor {}", addr);
                    self.replace_predecessor(Some(Link::new(stream, addr)));
                    self.expect_predecessor = false;
                    self.shutdown_deferred = false;
                }
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => {}
                Err(e) => panic!("Failed to accept connection: {}", e),
            }
        }

        fn drop_closed_links(&mut self) {
            if matches!(&self.successor, Some(l) if l.closed && !l.wrapper.has_queued()) {
                println!("    Successor closed the connection without NET_LEAVING, removing it");
                self.replace_successor(None);
            }
            if matches!(&self.predecessor, Some(l) if l.closed && !l.wrapper.has_queued()) {
                println!(
                    "    Predecessor closed the connection without NET_CLOSE_CONNECTION, removing it"
                );
                self.replace_predecessor(None);
            }
        }

        fn connect(&mut self, addr: SocketAddr) -> Link {
            let socket =
                std::net::TcpStream::connect(addr).expect("Failed to connect to successor");
            println!("    Connected to new successor {}", addr);
            socket
                .set_nonblocking(true)
                .expect("Failed to set socket non-blocking");
            Link::new(TcpStream::from_std(socket), addr)
        }

        fn replace_successor(&mut self, new: Option<Link>) {
            let old = std::mem::replace(&mut self.successor, None);
            self.close_link(old, "successor");
            if let Some(mut link) = new {
                self.poll
                    .registry()
                    .register(&mut link.stream, SUCCESSOR, Interest::READABLE)
                    .unwrap();
                self.successor = Some(link);
            }
        }

        fn replace_predecessor(&mut self, new: Option<Link>) {
            let old = std::mem::replace(&mut self.predecessor, None);
            self.close_link(old, "predecessor");
            if let Some(mut link) = new {
                self.poll
                    .registry()
                    .register(&mut link.stream, PREDECESSOR, Interest::READABLE)
                    .unwrap();
                self.predecessor = Some(link);
            }
        }

        fn close_link(&mut self, link: Option<Link>, name: &str) {
            if let Some(mut link) = link {
                if link.wrapper.has_queued() {
                    println!(
                        "    Warning: closing {} connection with unhandled PDUs",
                        name
                    );
                }
                let _ = self.poll.registry().deregister(&mut link.stream);
                let _ = link.stream.shutdown(Shutdown::Both);
            }
        }

        fn link(&mut self, successor: bool) -> &mut Link {
            let link = if successor {
                self.successor.as_mut()
            } else {
                self.predecessor.as_mut()
            };
            link.unwrap_or_else(|| {
                panic!(
                    "No {} connection",
                    if successor {
                        "successor"
                    } else {
                        "predecessor"
                    }
                )
            })
        }

        fn send_tcp(&mut self, successor: bool, pdu: PDU) {
            println!(
                "    -> {:?} to {}",
                pdu,
                if successor {
                    "successor"
                } else {
                    "predecessor"
                }
            );
            self.link(successor).send(pdu);
        }

        fn send_udp(&mut self, pdu: PDU, to: SocketAddr) {
            println!("    -> {:?} to {} (UDP)", pdu, to);
            self.udp_wrapper.send(&mut self.udp_socket, pdu, to);
        }

        fn send_alive(&mut self) {
            if self
                .last_alive
                .map_or(true, |t| t.elapsed() >= ALIVE_INTERVAL)
            {
                self.last_alive = Some(Instant::now());
                self.send_udp(NetAlivePdu::new().into(), self.tracker_addr);
                println!(
                    "       Hash range: ({}, {}), {} entries stored",
                    self.hash_range.0,
                    self.hash_range.1,
                    self.values.len()
                );
            }
        }
    }

    // Util functions
    impl Node {
        fn set_range(&mut self, min: u8, max: u8) {
            self.hash_range = (min, max);
            println!("    Hash range is now ({}, {})", min, max);
        }

        fn split_range(&mut self) -> (u8, u8) {
            let (min, max) = self.hash_range;
            assert!(min < max, "cannot split a range with span 0");
            let maxp = (max - min) / 2 + min;
            self.set_range(min, maxp);
            println!("    The new successor gets ({}, {})", maxp + 1, max);
            (maxp + 1, max)
        }

        fn own_listen_addr(&self) -> SocketAddrV4 {
            let port = self.listen_socket.local_addr().unwrap().port();
            SocketAddrV4::new(self.own_address.expect("Own address not known yet"), port)
        }

        fn transfer(&mut self, to_successor: bool, range_start: u8, range_end: u8) {
            let (moving, keep): (Vec<Entry>, Vec<Entry>) = self
                .values
                .drain(..)
                .partition(|e| (range_start..=range_end).contains(&e.hash()));
            self.values = keep;

            let count = moving.len();
            let link = self.link(to_successor);
            for e in moving {
                link.send(ValInsertPdu::new(e.ssn, e.name, e.email).into());
            }
            println!(
                "    -> {} x ValInsert to {} (entries for range ({}, {})), {} entries left",
                count,
                if to_successor {
                    "successor"
                } else {
                    "predecessor"
                },
                range_start,
                range_end,
                self.values.len()
            );
        }

        fn in_my_range(&self, ssn: &String) -> bool {
            let (min, max) = self.hash_range;
            let ssn_hash = Entry::hash_ssn(ssn);
            min <= ssn_hash && ssn_hash <= max
        }
    }
}
