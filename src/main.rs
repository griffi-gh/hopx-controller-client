use anyhow::{Context, Result};
use async_ringbuf::{
    AsyncHeapRb,
    traits::{AsyncConsumer, AsyncProducer},
};
use async_stream::try_stream;
use btleplug::{
    api::{Central, CentralEvent, Manager as _, Peripheral, ScanFilter, WriteType},
    platform::Manager,
};
use futures::{Stream, StreamExt, TryStreamExt, pin_mut};
use ringbuf::traits::Split;
use strum::FromRepr;
use tokio::task::JoinHandle;
use uuid::{Uuid, uuid};

const NORDIC_UART_SERVICE: Uuid = uuid!("6e400001-b5a3-f393-e0a9-e50e24dcca9e");

const TRIKI_CHAR_CONTROL: Uuid = uuid!("6e400002-b5a3-f393-e0a9-e50e24dcca9e");
const TRIKI_CHAR_NOTIFY: Uuid = uuid!("6e400003-b5a3-f393-e0a9-e50e24dcca9e");

const TRIKI_CMD_ENABLE: u64 = 0x201000d007340003;
const TRIKI_CMD_DISABLE: u64 = 0x2000000000000000;

#[repr(u16)]
#[derive(FromRepr)]
enum TrikiPacketType {
    Init = 0x21,
    Data = 0x22,
}

#[derive(Debug)]
struct TrikiDataPacket {
    gyro_x: u16,
    gyro_y: u16,
    gyro_z: u16,
    accel_x: u16,
    accel_y: u16,
    accel_z: u16,
}

fn parse_triki_packets(
    cons: &mut impl AsyncConsumer<Item = u8>,
) -> impl Stream<Item = Result<TrikiDataPacket>> {
    try_stream! {
        loop {
            let mut packet_header = [0; 2];
            cons.pop_exact(&mut packet_header[..]).await.unwrap();
            let packet_type_raw = u16::from_le_bytes(packet_header);
            let packet_type = TrikiPacketType::from_repr(packet_type_raw);

            match packet_type {
                Some(TrikiPacketType::Init) => {
                    let mut idk: [u8; _] = [0, 0, 0];
                    cons.pop_exact(&mut idk[..]).await.unwrap();
                }
                Some(TrikiPacketType::Data) => {
                    let mut packet_body: [u8; _] = [0; 12];
                    cons.pop_exact(&mut packet_body[..]).await.unwrap();

                    let mut chunks = packet_body.chunks_exact(2);
                    let mut next =
                        || u16::from_le_bytes(chunks.next().unwrap().try_into().unwrap());

                    let packet = TrikiDataPacket {
                        gyro_x: next(),
                        gyro_y: next(),
                        gyro_z: next(),
                        accel_x: next(),
                        accel_y: next(),
                        accel_z: next(),
                    };
                    yield packet;
                }
                None => panic!("unhandled packet type: {:?}", packet_type_raw),
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    tracing_subscriber::fmt::init();

    let manager = Manager::new().await?;
    let adapters = manager.adapters().await?;
    let central = adapters.first().context("no bt adapter found")?;

    let mut events = central.events().await?;

    central
        .start_scan(ScanFilter {
            services: vec![NORDIC_UART_SERVICE],
        })
        .await?;

    let peripheral = 'outer: loop {
        if let Some(CentralEvent::DeviceDiscovered(id)) = events.next().await
            && let peripheral = central.peripheral(&id).await?
            && let Some(properties) = peripheral.properties().await?
            && properties
                .local_name
                .is_some_and(|name| name.starts_with("Triki"))
        {
            break 'outer peripheral;
        }
    };

    tracing::info!(
        id = peripheral.id().to_string(),
        "found peripheral, connecting..."
    );
    peripheral.connect().await?;

    tracing::info!("discovering services...");
    peripheral.discover_services().await?;

    let services = peripheral.services();
    let service = services
        .iter()
        .find(|service| service.primary && service.uuid == NORDIC_UART_SERVICE)
        .context("Nordic Semiconductor UART service not found")?;

    let notify_characteristic = service
        .characteristics
        .iter()
        .find(|characteristic| characteristic.uuid == TRIKI_CHAR_NOTIFY)
        .context("notify characteristic not found")?;

    let control_characteristic = service
        .characteristics
        .iter()
        .find(|characteristic| characteristic.uuid == TRIKI_CHAR_CONTROL)
        .context("control characteristic not found")?;

    tracing::info!("subscribe notify_characteristic...");
    peripheral.subscribe(notify_characteristic).await?;
    let mut notifications = peripheral.notifications().await?;

    tracing::info!("enabling streaming...");
    peripheral
        .write(
            control_characteristic,
            &TRIKI_CMD_ENABLE.to_be_bytes(),
            WriteType::WithoutResponse,
        )
        .await?;

    tracing::info!("spawn listener thread..");

    let buf: AsyncHeapRb<u8> = AsyncHeapRb::new(128);
    let (mut prod, mut cons) = buf.split();

    let poll_task = tokio::task::spawn(async move {
        while let Some(notification) = notifications.next().await {
            prod.push_iter_all(notification.value.into_iter()).await;
        }
    });

    // let (packet_tx, packet_rx) = crossbeam_channel::unbounded();
    let main_task: JoinHandle<Result<_>> = tokio::task::spawn(async move {
        let parser_stream = parse_triki_packets(&mut cons);
        pin_mut!(parser_stream);
        while let Some(packet) = parser_stream.try_next().await? {
            tracing::info!("packet: {:?}", packet);
        }
        Ok(())
    });

    tokio::signal::ctrl_c().await?;

    tracing::info!("stopping..");
    main_task.abort();
    poll_task.abort();

    tracing::info!("unsubscribe..");
    peripheral.unsubscribe(notify_characteristic).await?;

    tracing::info!("send stop command..");
    peripheral
        .write(
            control_characteristic,
            &TRIKI_CMD_DISABLE.to_be_bytes(),
            WriteType::WithoutResponse,
        )
        .await?;

    tracing::info!("disconnecting..");
    peripheral.disconnect().await?;

    Ok(())
}
