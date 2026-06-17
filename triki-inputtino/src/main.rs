use anyhow::Result;
use futures::TryStreamExt;
use inputtino::PS5Joypad;
use std::pin::pin;

use triki_client::ble::{TrikiBleDevice, TrikiBlePacket};

const ACCEL_LSB_PER_G: f32 = 1024.0;
const G_MS2: f32 = 9.80665;
const ACCEL_SCALE: f32 = G_MS2 / ACCEL_LSB_PER_G;

const GYRO_DPS_PER_LSB: f32 = 0.070;
const GYRO_SCALE: f32 = GYRO_DPS_PER_LSB * (std::f32::consts::PI / 180.0);

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    tracing::info!("creating virtual device");
    let definition = inputtino::DeviceDefinition::new(
        "Triki virtual controller",
        0x054C,
        0x0CE6,
        0x8111,
        "00:11:22:33:44",
        "00:11:22:33:44",
    );
    let joypad = PS5Joypad::new(&definition)?;

    tracing::info!("connecting to controlller");
    let mut device = TrikiBleDevice::scan().await?;
    device.connect().await?;
    let mut packets = pin!(device.packets_stream().await?);
    device.imu_enable().await?;

    tracing::info!("ready");

    while let Some(packet) = packets.try_next().await? {
        if let TrikiBlePacket::ImuData {
            gyro_x,
            gyro_y,
            gyro_z,
            accel_x,
            accel_y,
            accel_z,
            ..
        } = packet
        {
            joypad.set_motion(
                inputtino::JoypadMotionType::ACCELERATION,
                -accel_x as f32 * ACCEL_SCALE,
                accel_y as f32 * ACCEL_SCALE,
                accel_z as f32 * ACCEL_SCALE,
            );
            joypad.set_motion(
                inputtino::JoypadMotionType::GYROSCOPE,
                -gyro_x as f32 * GYRO_SCALE,
                gyro_y as f32 * GYRO_SCALE,
                gyro_z as f32 * GYRO_SCALE,
            );
        }
    }

    // joypad.set_motion(inputtino::JoypadMotionType::GYROSCOPE);
    // joypad.set_motion(JoypadMotionType::, x, y, z);

    Ok(())
}
