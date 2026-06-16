use anyhow::Result;
use futures::TryStreamExt;
use std::pin::pin;

use triki_client::ble::{TrikiBleDevice, TrikiBlePacket};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let mut device = TrikiBleDevice::scan().await?;
    device.connect().await?;

    let mut packets = pin!(device.packets_stream().await?);
    device.imu_enable().await?;

    tokio::select! {
        result = tokio::signal::ctrl_c() => result?,
        result = async {
            let mut prev_button_state = false;
            while let Some(packet) = packets.try_next().await? {
                if let TrikiBlePacket::ImuData { button, .. } = packet
                    && prev_button_state != button
                {
                    prev_button_state = button;
                    device.led_set(button).await?;
                }
                tracing::info!("packet: {packet:?}");
            }
            Ok::<_, anyhow::Error>(())
        } => result?,
    }

    device.led_set(false).await?;
    device.imu_disable().await?;

    device.disconnect().await?;

    Ok(())
}
