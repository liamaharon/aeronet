//! What the server does when a client stops reading from, or only slowly
//! reads from, its socket.
#![cfg(not(target_family = "wasm"))]

use {
    aeronet_io::{
        Session, anyhow,
        connection::{DisconnectReason, Disconnected},
        server::Server,
    },
    aeronet_transport::{
        AeronetTransportPlugin, MemoryLimitExceeded, Transport, TransportConfig,
        lane::{LaneIndex, LaneKind},
    },
    aeronet_websocket::{
        client::{ClientConfig, WebSocketClient, WebSocketClientPlugin},
        server::{ServerConfig, WebSocketServer, WebSocketServerPlugin},
    },
    bevy::prelude::*,
    bevy_platform::time::Instant,
    core::{
        net::{Ipv4Addr, SocketAddr},
        time::Duration,
    },
    std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        thread,
    },
    tokio_tungstenite::tungstenite,
};

const LANES: [LaneKind; 1] = [LaneKind::ReliableOrdered];
const LANE: LaneIndex = LaneIndex::new(0);
/// Matches the pace of a game server loop.
const UPDATE_INTERVAL: Duration = Duration::from_millis(16);
const HEARTBEAT: Duration = Duration::from_secs(5);
const MESSAGE_LEN: usize = 1024;
/// Sent to each client when it connects, like the state of a large world.
const GREETING_LEN: usize = 1024 * 1024;

/// Bytes the server sends each client as soon as it connects.
#[derive(Resource)]
struct Greeting(usize);

#[derive(Resource, Default)]
struct Received(usize);

#[derive(Resource, Default)]
struct Disconnects(Vec<anyhow::Error>);

/// Most memory that a session has used, including its queue for the socket.
#[derive(Resource, Default)]
struct PeakMemory(usize);

fn push(transport: &mut Transport, len: usize) {
    for _ in 0..len / MESSAGE_LEN {
        transport
            .send
            .push(LANE, vec![7; MESSAGE_LEN].into(), Instant::now())
            .unwrap();
    }
}

fn attach_transport(
    trigger: On<Add, Session>,
    sessions: Query<&Session>,
    greeting: Option<Res<Greeting>>,
    mut commands: Commands,
) {
    let now = Instant::now();
    let session = sessions.get(trigger.entity).unwrap();
    let mut transport = Transport::new(session, LANES, LANES, now).unwrap();
    if let Some(greeting) = greeting {
        push(&mut transport, greeting.0);
    }
    commands.entity(trigger.entity).insert((
        transport,
        TransportConfig {
            heartbeat_interval: Some(HEARTBEAT),
            ..default()
        },
    ));
}

fn record_disconnect(trigger: On<Disconnected>, mut disconnects: ResMut<Disconnects>) {
    disconnects.0.push(match &trigger.reason {
        DisconnectReason::ByError(err) => match err.downcast_ref::<MemoryLimitExceeded>() {
            Some(err) => err.clone().into(),
            None => anyhow::anyhow!("{err:#}"),
        },
        reason => anyhow::anyhow!("{reason:?}"),
    });
}

fn disconnects(app: &App) -> &[anyhow::Error] {
    &app.world().resource::<Disconnects>().0
}

fn record_peak_memory(sessions: Query<(&Session, &Transport)>, mut peak: ResMut<PeakMemory>) {
    for (session, transport) in &sessions {
        peak.0 = peak
            .0
            .max(transport.memory_used() + session.send_queue_bytes);
    }
}

fn drain_received(mut transports: Query<&mut Transport>, mut received: ResMut<Received>) {
    for mut transport in &mut transports {
        for msg in transport.recv.msgs.drain() {
            received.0 += msg.payload.len();
        }
        transport.recv.acks.drain().for_each(drop);
    }
}

fn run_until(apps: &mut [&mut App], mut condition: impl FnMut(&mut [&mut App]) -> bool) {
    let start = Instant::now();
    while !condition(apps) {
        assert!(start.elapsed() < Duration::from_secs(60), "timed out");
        for app in &mut *apps {
            app.update();
        }
        thread::sleep(UPDATE_INTERVAL);
    }
}

fn app() -> App {
    let mut app = App::new();
    app.add_plugins((MinimalPlugins, AeronetTransportPlugin))
        .init_resource::<Received>()
        .init_resource::<Disconnects>()
        .init_resource::<PeakMemory>()
        .add_observer(attach_transport)
        .add_observer(record_disconnect)
        .add_systems(Update, (record_peak_memory, drain_received));
    app
}

fn server(port: u16, greeting: usize) -> App {
    let mut app = app();
    app.add_plugins(WebSocketServerPlugin)
        .insert_resource(Greeting(greeting));
    WebSocketServer::open(
        ServerConfig::builder()
            .with_bind_address((Ipv4Addr::LOCALHOST, port).into())
            .with_no_encryption(),
    )
    .apply(app.world_mut().spawn_empty());
    run_until(&mut [&mut app], |apps| {
        let world = apps[0].world_mut();
        world.query::<&Server>().iter(world).next().is_some()
    });
    app
}

fn client(port: u16) -> App {
    let mut app = app();
    app.add_plugins(WebSocketClientPlugin);
    WebSocketClient::connect(
        ClientConfig::builder().with_no_encryption(),
        format!("ws://127.0.0.1:{port}/"),
    )
    .apply(app.world_mut().spawn_empty());
    app
}

/// Relays a connection, passing the server's data on at `bytes_per_sec`.
fn slow_link(server_port: u16, bytes_per_sec: usize) -> u16 {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        let mut server = TcpStream::connect((Ipv4Addr::LOCALHOST, server_port)).unwrap();
        client.set_nodelay(true).unwrap();
        server.set_nodelay(true).unwrap();
        let (mut client_up, mut server_up) =
            (client.try_clone().unwrap(), server.try_clone().unwrap());
        thread::spawn(move || std::io::copy(&mut client_up, &mut server_up));

        let mut chunk = vec![0; (bytes_per_sec / 50).max(1)];
        while let Ok(read) = server.read(&mut chunk) {
            if read == 0 || client.write_all(&chunk[..read]).is_err() {
                break;
            }
            #[expect(clippy::cast_precision_loss, reason = "small numbers")]
            thread::sleep(Duration::from_secs_f64(read as f64 / bytes_per_sec as f64));
        }
    });
    port
}

#[test]
fn client_that_stops_reading_is_disconnected_at_the_memory_limit() {
    const PORT: u16 = 29200;
    const UPDATE_LEN: usize = 16 * 1024;

    let mut server = server(PORT, GREETING_LEN);
    // the world keeps changing, and each change is sent to the client
    server.add_systems(Update, |mut transports: Query<&mut Transport>| {
        for mut transport in &mut transports {
            push(&mut transport, UPDATE_LEN);
        }
    });

    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, PORT));
    let handshake = thread::spawn(move || {
        let stream = TcpStream::connect(addr).unwrap();
        tungstenite::client(format!("ws://{addr}/"), stream)
            .unwrap()
            .0
    });
    run_until(&mut [&mut server], |apps| !disconnects(&apps[0]).is_empty());
    // up to here the socket was open, but nothing ever read from it
    drop(handshake.join().unwrap());

    let disconnects = disconnects(&server);
    assert!(
        disconnects.len() == 1 && disconnects[0].is::<MemoryLimitExceeded>(),
        "{disconnects:?}"
    );
    let peak = server.world().resource::<PeakMemory>().0;
    let limit = TransportConfig::default().max_memory_usage;
    assert!(
        peak < limit + 4 * UPDATE_LEN,
        "used {peak} bytes with a limit of {limit}"
    );
}

#[test]
fn slow_client_stays_connected_through_a_large_burst() {
    const PORT: u16 = 29201;
    burst_arrives(PORT, slow_link(PORT, 256 * 1024));
}

#[test]
fn healthy_client_stays_connected_through_a_large_burst() {
    const PORT: u16 = 29202;
    burst_arrives(PORT, PORT);
}

fn burst_arrives(server_port: u16, client_port: u16) {
    let mut server = server(server_port, GREETING_LEN);
    let mut client = client(client_port);
    run_until(&mut [&mut server, &mut client], |apps| {
        assert!(
            disconnects(&apps[0]).is_empty(),
            "{:?}",
            disconnects(&apps[0])
        );
        apps[1].world().resource::<Received>().0 == GREETING_LEN
    });

    // and the queue for the socket empties again
    run_until(&mut [&mut server, &mut client], |apps| {
        let world = apps[0].world_mut();
        world
            .query::<&Session>()
            .iter(world)
            .all(|session| session.send_queue_bytes == 0)
    });
    assert!(disconnects(&server).is_empty());
}
