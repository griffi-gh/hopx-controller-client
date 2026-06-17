use anyhow::{Context, Result};
use async_stream::try_stream;
use btleplug::{
    api::{
        Central, CentralEvent, Characteristic, Manager as _, Peripheral as _, ScanFilter, WriteType,
    },
    platform::{Manager, Peripheral},
};
use bytes::Bytes;
use futures::{Stream, StreamExt};
use strum::FromRepr;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::io::StreamReader;
use tracing::instrument;
use uuid::{Uuid, uuid};

const NORDIC_UART_SERVICE: Uuid = uuid!("6e400001-b5a3-f393-e0a9-e50e24dcca9e");

const TRIKI_CHAR_CONTROL: Uuid = uuid!("6e400002-b5a3-f393-e0a9-e50e24dcca9e");
const TRIKI_CHAR_NOTIFY: Uuid = uuid!("6e400003-b5a3-f393-e0a9-e50e24dcca9e");
const TRIKI_CHAR_LED: Uuid = uuid!("6e400004-b5a3-f393-e0a9-e50e24dcca9e");

const TRIKI_CMD_ENABLE: u64 = 0x201000d007340003;
const TRIKI_CMD_DISABLE: u64 = 0x2000000000000000;

#[repr(u8)]
#[derive(FromRepr)]
enum TrikiBlePacketType {
    Init = 0x21,
    ImuData = 0x22,
}

#[derive(Debug)]
#[allow(unused)]
pub enum TrikiBlePacket {
    Init {
        mystery_params: [u8; 4],
    },
    ImuData {
        button: bool,
        gyro_z: i16,
        gyro_y: i16,
        gyro_x: i16,
        accel_z: i16,
        accel_y: i16,
        accel_x: i16,
    },
}

fn parse_triki_packets(
    mut reader: impl AsyncRead + Unpin,
) -> impl Stream<Item = Result<TrikiBlePacket>> {
    try_stream! {
        loop {
            let packet_type_raw = reader.read_u8().await?;
            let packet_type = TrikiBlePacketType::from_repr(packet_type_raw);

            match packet_type {
                Some(TrikiBlePacketType::Init) => {
                    let mut mystery_params = [0, 0, 0, 0];
                    reader.read_exact(&mut mystery_params[..]).await.unwrap();
                    yield TrikiBlePacket::Init { mystery_params }
                }
                Some(TrikiBlePacketType::ImuData) => {
                    yield TrikiBlePacket::ImuData {
                        button: reader.read_u8().await? != 0,
                        gyro_z: reader.read_u16_le().await? as i16,
                        gyro_y: reader.read_u16_le().await? as i16,
                        gyro_x: reader.read_u16_le().await? as i16,
                        accel_z: reader.read_u16_le().await? as i16,
                        accel_y: reader.read_u16_le().await? as i16,
                        accel_x: reader.read_u16_le().await? as i16,
                    };
                }
                None => {
                    let mut debug_peek: [u8; _] = [0; 8];
                    reader.read_exact(&mut debug_peek[..]).await.unwrap();
                    Err(anyhow::format_err!(
                        "unhandled packet type: 0x{:04x}, next {:02x?}",
                        packet_type_raw,
                        debug_peek
                    ))?;
                }
            }
        }
    }
}

pub struct TrikiBleDevice {
    peripheral: Peripheral,
    control_characteristic: Option<Characteristic>,
    notify_characteristic: Option<Characteristic>,
    led_characteristic: Option<Characteristic>,
}

impl TrikiBleDevice {
    #[instrument]
    pub async fn scan() -> Result<TrikiBleDevice> {
        // TODO: return multiple/stream of devices

        tracing::debug!("looking for device...");

        let manager = Manager::new().await?;
        let adapters = manager.adapters().await?;
        let adapter = adapters.first().context("no bt adapter found")?;

        let mut events = adapter.events().await?;
        adapter.start_scan(ScanFilter::default()).await?;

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

        Ok(TrikiBleDevice {
            peripheral,
            control_characteristic: None,
            notify_characteristic: None,
            led_characteristic: None,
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

        self.led_characteristic = Some(
            service
                .characteristics
                .iter()
                .find(|characteristic| characteristic.uuid == TRIKI_CHAR_LED)
                .context("led characteristic not found")?
                .clone(),
        );

        Ok(())
    }

    #[instrument(skip(self))]
    pub async fn imu_enable(&self) -> Result<()> {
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
    pub async fn imu_disable(&self) -> Result<()> {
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
    pub async fn led_set(&self, state: bool) -> Result<()> {
        tracing::debug!(state = state);
        self.peripheral
            .write(
                self.led_characteristic.as_ref().context("not connected")?,
                &[if state { 0x01 } else { 0x00 }],
                WriteType::WithoutResponse,
            )
            .await?;
        Ok(())
    }

    pub async fn led_get(&self) -> Result<bool> {
        let value = self
            .peripheral
            .read(self.led_characteristic.as_ref().context("not connected")?)
            .await?;
        Ok(value[0] == 0x01)
    }

    #[instrument(skip(self))]
    pub async fn packets_stream(&self) -> Result<impl Stream<Item = Result<TrikiBlePacket>>> {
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
