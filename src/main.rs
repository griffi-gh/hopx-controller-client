use std::pin::pin;

use anyhow::Result;

mod ble;
use ble::TrikiDevice;
use futures::TryStreamExt;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let mut device = TrikiDevice::scan().await?;
    device.connect().await?;

    let mut packets = pin!(device.packets().await?);
    device.enable().await?;

    tokio::select! {
        result = tokio::signal::ctrl_c() => result?,
        result = async {
            while let Some(packet) = packets.try_next().await? {
                tracing::info!("packet: {packet:?}");
            }
            Ok::<_, anyhow::Error>(())
        } => result?,
    }

    device.disable().await?;
    device.disconnect().await?;

    Ok(())
}
