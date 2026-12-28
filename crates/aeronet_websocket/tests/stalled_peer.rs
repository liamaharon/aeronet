//! What the server does when a client reads slowly from its socket, or stops.
#![cfg(not(target_family = "wasm"))]

use {
    aeronet_io::{Session, server::Server},
    aeronet_transport::{
        AeronetTransportPlugin, Transport, TransportConfig,
        lane::{LaneIndex, LaneKind},
    },
    aeronet_websocket::{
        client::{ClientConfig, WebSocketClient, WebSocketClientPlugin},
        server::{ServerConfig, WebSocketServer, WebSocketServerPlugin},
    },
    bevy::prelude::*,
    bevy_platform::time::Instant,
    core::{net::Ipv4Addr, time::Duration},
    std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        thread,
    },
    tokio_tungstenite::tungstenite,
};

const LANES: [LaneKind; 1] = [LaneKind::ReliableOrdered];
const MESSAGE_LEN: usize = 1024;
/// Far more than a client is sent at once in practice.
const BURST_LEN: usize = 1024 * 1024;

fn app() -> App {
    let mut app = App::new();
    app.add_plugins((MinimalPlugins, AeronetTransportPlugin))
        .add_observer(
            |trigger: On<Add, Session>, sessions: Query<&Session>, mut commands: Commands| {
                let session = sessions.get(trigger.entity).unwrap();
                let transport = Transport::new(session, LANES, LANES, Instant::now()).unwrap();
                commands.entity(trigger.entity).insert(transport);
            },
        );
    app
}

fn server(port: u16) -> App {
    let mut app = app();
    app.add_plugins(WebSocketServerPlugin);
    let config = ServerConfig::builder()
        .with_bind_address((Ipv4Addr::LOCALHOST, port).into())
        .with_no_encryption();
    WebSocketServer::open(config).apply(app.world_mut().spawn_empty());
    update_until(&mut [&mut app], |apps| {
        let world = apps[0].world_mut();
        world.query::<&Server>().single(world).is_ok()
    });
    app
}

fn update_until(apps: &mut [&mut App], mut done: impl FnMut(&mut [&mut App]) -> bool) {
    let start = Instant::now();
    while !done(apps) {
        assert!(start.elapsed() < Duration::from_secs(60), "timed out");
        for app in &mut *apps {
            app.update();
        }
        thread::sleep(Duration::from_millis(16));
    }
}

fn transport(app: &mut App) -> Option<(&Session, Mut<'_, Transport>)> {
    let world = app.world_mut();
    world
        .query::<(&Session, &mut Transport)>()
        .single_mut(world)
        .ok()
}

fn push(transport: &mut Transport, len: usize) {
    for _ in 0..len / MESSAGE_LEN {
        let message = vec![7; MESSAGE_LEN].into();
        transport
            .send
            .push(LaneIndex::new(0), message, Instant::now())
            .unwrap();
    }
}

#[test]
fn client_that_stops_reading_is_dropped_at_the_memory_limit() {
    const PORT: u16 = 29200;

    let mut server = server(PORT);
    let client = thread::spawn(|| {
        let socket = TcpStream::connect((Ipv4Addr::LOCALHOST, PORT)).unwrap();
        let (client, _) = tungstenite::client("ws://localhost", socket).unwrap();
        client
    });
    update_until(&mut [&mut server], |apps| transport(apps[0]).is_some());

    let mut peak = 0;
    update_until(&mut [&mut server], |apps| {
        let Some((session, mut transport)) = transport(apps[0]) else {
            return true;
        };
        let queued = session.send_queue_len * session.mtu();
        peak = peak.max(transport.memory_used() + queued);
        push(&mut transport, 16 * MESSAGE_LEN);
        false
    });
    // the socket was open until here, but nothing read from it
    drop(client.join().unwrap());

    let limit = TransportConfig::default().max_memory_usage;
    assert!((limit / 2..limit * 2).contains(&peak), "used {peak} bytes");
}

#[test]
fn healthy_client_receives_a_burst() {
    const PORT: u16 = 29201;
    burst_arrives(PORT, PORT);
}

#[test]
fn slow_client_receives_a_burst() {
    const PORT: u16 = 29202;
    burst_arrives(PORT, slow_link(PORT, 128 * 1024));
}

fn burst_arrives(server_port: u16, client_port: u16) {
    let mut server = server(server_port);
    let mut client = app();
    client.add_plugins(WebSocketClientPlugin);
    WebSocketClient::connect(
        ClientConfig::builder().with_no_encryption(),
        format!("ws://127.0.0.1:{client_port}"),
    )
    .apply(client.world_mut().spawn_empty());
    update_until(&mut [&mut server, &mut client], |apps| {
        transport(apps[0]).is_some() && transport(apps[1]).is_some()
    });

    push(&mut transport(&mut server).unwrap().1, BURST_LEN);
    let mut received = 0;
    update_until(&mut [&mut server, &mut client], |apps| {
        let (_, mut transport) = transport(apps[1]).expect("should stay connected");
        received += transport.recv.msgs.drain().count() * MESSAGE_LEN;
        received == BURST_LEN
    });

    // and is not sent it over and over: some is resent while the OS still
    // buffers it, but without holding back it was sent 9 times
    let (session, _) = transport(&mut server).expect("should stay connected");
    let sent = session.stats.bytes_sent.0;
    assert!(sent < BURST_LEN * 4, "sent {sent} bytes");
}

/// Relays one connection, passing on what the server sends at `bytes_per_sec`.
fn slow_link(server_port: u16, bytes_per_sec: usize) -> u16 {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        let mut server = TcpStream::connect((Ipv4Addr::LOCALHOST, server_port)).unwrap();
        let (mut from, mut to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
        thread::spawn(move || std::io::copy(&mut from, &mut to));

        let mut chunk = vec![0; bytes_per_sec / 50];
        while let Ok(len @ 1..) = server.read(&mut chunk) {
            thread::sleep(Duration::from_millis(20));
            if client.write_all(&chunk[..len]).is_err() {
                break;
            }
        }
    });
    port
}
