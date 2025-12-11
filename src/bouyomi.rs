use anyhow::{Context, Result};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

/// Simple BouyomiChan client (TCP 50001).
/// Protocol: https://chi.usamimi.info/Program/Application/BouyomiChan/
pub struct BouyomiClient {
    addr: String,
}

impl BouyomiClient {
    pub fn new(addr: String) -> Self {
        BouyomiClient { addr }
    }

    pub async fn talk(&self, text: &str) -> Result<()> {
        let packet = build_packet(text);
        let mut stream = TcpStream::connect(&self.addr)
            .await
            .with_context(|| format!("connect to BouyomiChan at {}", self.addr))?;
        stream
            .write_all(&packet)
            .await
            .with_context(|| format!("write to BouyomiChan at {}", self.addr))?;
        Ok(())
    }
}

fn build_packet(text: &str) -> Vec<u8> {
    // command=1 (talk), speed/tone/volume = -1 (use default), voice=0 (デフォルト音源), code=0 (UTF-8)
    // layout: command(u16), speed(u16), tone(u16), volume(u16), voice(u16), code(u16), len(u32), text(bytes)
    let mut buf = Vec::with_capacity(15 + text.len());
    let text_bytes = text.as_bytes();
    buf.extend_from_slice(&1u16.to_le_bytes()); // command (talk)
    buf.extend_from_slice(&0xFFFFu16.to_le_bytes()); // speed
    buf.extend_from_slice(&0xFFFFu16.to_le_bytes()); // tone
    buf.extend_from_slice(&0xFFFFu16.to_le_bytes()); // volume
    buf.extend_from_slice(&0u16.to_le_bytes()); // voice (0=default)
    buf.extend_from_slice(&0u16.to_le_bytes()); // code UTF-8
    buf.extend_from_slice(&(text_bytes.len() as u32).to_le_bytes());
    buf.extend_from_slice(text_bytes);
    buf
}
