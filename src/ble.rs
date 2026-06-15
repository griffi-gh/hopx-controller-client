use anyhow::{Context, Result};
use async_stream::try_stream;
use btleplug::{
    api::{
        Central, CentralEvent, Characteristic, Manager as _, Peripheral as _, ScanFilter, WriteType,
    },
    platform::{Manager, Peripheral},
};
use bytes::Bytes;
use futures::{Stream, StreamExt, TryStreamExt, pin_mut};
use strum::FromRepr;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::io::StreamReader;
use tracing::instrument;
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
    ImuData = 0x22,
}

#[derive(Debug)]
pub enum TrikiPacket {
    Init,
    ImuData {
        gyro_x: i16,
        gyro_y: i16,
        gyro_z: i16,
        accel_x: i16,
        accel_y: i16,
        accel_z: i16,
    },
}

fn parse_triki_packets(
    mut reader: impl AsyncRead + Unpin,
) -> impl Stream<Item = Result<TrikiPacket>> {
    try_stream! {
        loop {
            let mut packet_header = [0; 2];
            reader.read_exact(&mut packet_header[..]).await.unwrap();
            let packet_type_raw = u16::from_le_bytes(packet_header);
            let packet_type = TrikiPacketType::from_repr(packet_type_raw);

            match packet_type {
                Some(TrikiPacketType::Init) => {
                    let mut _idk: [u8; _] = [0, 0, 0];
                    reader.read_exact(&mut _idk[..]).await.unwrap();
                    yield TrikiPacket::Init;
                }
                Some(TrikiPacketType::ImuData) => {
                    let mut packet_body: [u8; _] = [0; 12];
                    reader.read_exact(&mut packet_body[..]).await.unwrap();

                    let mut chunks = packet_body.chunks_exact(2);
                    let mut next =
                        || i16::from_le_bytes(chunks.next().unwrap().try_into().unwrap());

                    yield TrikiPacket::ImuData {
                        gyro_x: next(),
                        gyro_y: next(),
                        gyro_z: next(),
                        accel_x: next(),
                        accel_y: next(),
                        accel_z: next(),
                    };
                }
                None => Err(anyhow::format_err!("unhandled packet type: {:?}", packet_type_raw))?,
            }
        }
    }
}

pub struct TrikiDevice {
    peripheral: Peripheral,
    control_characteristic: Option<Characteristic>,
    notify_characteristic: Option<Characteristic>,
}

impl TrikiDevice {
    #[instrument]
    pub async fn scan() -> Result<TrikiDevice> {
        // TODO: return multiple/stream of devices

        tracing::debug!("looking for device...");

        let manager = Manager::new().await?;
        let adapters = manager.adapters().await?;
        let adapter = adapters.first().context("no bt adapter found")?;

        let mut events = adapter.events().await?;
        adapter
            .start_scan(ScanFilter {
                services: vec![NORDIC_UART_SERVICE],
            })
            .await?;

        let peripheral = 'outer: loop {
            if let Some(CentralEvent::DeviceDiscovered(id)) = events.next().await
                && let peripheral = adapter.peripheral(&id).await?
                && let Some(properties) = peripheral.properties().await?
                && properties
                    .local_name
                    .is_some_and(|name| name.starts_with("Triki"))
            {
                break 'outer peripheral;
            }
        };

        Ok(TrikiDevice {
            peripheral,
            control_characteristic: None,
            notify_characteristic: None,
        })
    }

    #[instrument(skip(self))]
    pub async fn connect(&mut self) -> Result<()> {
        tracing::debug!(id = self.peripheral.id().to_string(), "connecting...");
        self.peripheral.connect().await?;

        tracing::debug!("discovering services...");
        self.peripheral.discover_services().await?;

        let services = self.peripheral.services();
        let service = services
            .iter()
            .find(|service| service.primary && service.uuid == NORDIC_UART_SERVICE)
            .context("Nordic Semiconductor UART service not found")?;

        self.notify_characteristic = Some(
            service
                .characteristics
                .iter()
                .find(|characteristic| characteristic.uuid == TRIKI_CHAR_NOTIFY)
                .context("notify characteristic not found")?
                .clone(),
        );

        self.control_characteristic = Some(
            service
                .characteristics
                .iter()
                .find(|characteristic| characteristic.uuid == TRIKI_CHAR_CONTROL)
                .context("control characteristic not found")?
                .clone(),
        );

        Ok(())
    }

    #[instrument(skip(self))]
    pub async fn enable(&self) -> Result<()> {
        tracing::debug!("subscribe notify_characteristic...");
        self.peripheral
            .subscribe(
                self.notify_characteristic
                    .as_ref()
                    .context("not connected")?,
            )
            .await?;

        tracing::debug!("send enable cmd...");
        self.peripheral
            .write(
                self.control_characteristic
                    .as_ref()
                    .context("not connected")?,
                &TRIKI_CMD_ENABLE.to_be_bytes(),
                WriteType::WithoutResponse,
            )
            .await?;

        Ok(())
    }

    #[instrument(skip(self))]
    pub async fn disable(&self) -> Result<()> {
        tracing::debug!("unsubscribe notify_characteristic...");
        self.peripheral
            .unsubscribe(
                self.notify_characteristic
                    .as_ref()
                    .context("not connected")?,
            )
            .await?;

        tracing::debug!("send disable cmd...");
        self.peripheral
            .write(
                self.control_characteristic
                    .as_ref()
                    .context("not connected")?,
                &TRIKI_CMD_DISABLE.to_be_bytes(),
                WriteType::WithoutResponse,
            )
            .await?;

        Ok(())
    }

    #[instrument(skip(self))]
    pub async fn packets(&self) -> Result<impl Stream<Item = Result<TrikiPacket>>> {
        let notifications = self.peripheral.notifications().await?;
        let byte_stream = notifications.map(|n| Ok::<_, std::io::Error>(Bytes::from(n.value)));
        let reader = StreamReader::new(byte_stream);
        Ok(parse_triki_packets(reader))
    }

    #[instrument(skip(self))]
    pub async fn disconnect(&self) -> Result<()> {
        tracing::debug!("disconnecting...");
        self.peripheral.disconnect().await?;
        Ok(())
    }
}
