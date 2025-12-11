use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use quick_xml::de::from_str;
use quick_xml::se::to_string;
use serde::{Deserialize, Serialize};
use tokio::fs;

use crate::types::CommentRecord;

#[derive(Debug, Serialize, Deserialize, Default)]
#[serde(rename = "log")]
struct Log {
    #[serde(rename = "comment", default)]
    comments: Vec<CommentNode>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct CommentNode {
    #[serde(rename = "@no")]
    no: String,
    #[serde(rename = "@time")]
    time: String,
    #[serde(rename = "@owner")]
    owner: String,
    #[serde(rename = "@service")]
    service: String,
    #[serde(rename = "@handle")]
    handle: String,
    #[serde(rename = "$value")]
    text: String,
}

impl From<&CommentRecord> for CommentNode {
    fn from(src: &CommentRecord) -> Self {
        CommentNode {
            no: "0".to_string(),
            time: src.unix_time.to_string(),
            owner: "0".to_string(),
            service: src.service.clone(),
            handle: src.handle.clone(),
            text: src.body.clone(),
        }
    }
}

pub struct CommentWriter {
    path: PathBuf,
    max_entries: usize,
    keep_after_trim: usize,
}

impl CommentWriter {
    pub fn new(path: impl Into<PathBuf>, max_entries: usize, keep_after_trim: usize) -> Self {
        CommentWriter {
            path: path.into(),
            max_entries,
            keep_after_trim,
        }
    }

    pub async fn append(&self, entry: &CommentRecord) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)
                .await
                .with_context(|| format!("failed to create parent dir {:?}", parent))?;
        }

        let mut log = read_log(&self.path).await.unwrap_or_default();
        log.comments.push(CommentNode::from(entry));

        if log.comments.len() > self.max_entries {
            let keep = self.keep_after_trim.min(log.comments.len());
            let start = log.comments.len().saturating_sub(keep);
            log.comments.drain(0..start);
        }

        let xml = to_string(&log)?;
        fs::write(&self.path, xml)
            .await
            .with_context(|| format!("failed to write {:?}", self.path))?;
        Ok(())
    }
}

async fn read_log(path: &Path) -> Result<Log> {
    let raw = match fs::read_to_string(path).await {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Log::default()),
        Err(e) => return Err(e.into()),
    };
    let log: Log = from_str(&raw).with_context(|| "failed to parse comment.xml")?;
    Ok(log)
}

async fn _write_log(log: &Path) -> Result<()> {
    let xml = to_string(log)?;
    println!("{}", xml);
    Ok(())
}
