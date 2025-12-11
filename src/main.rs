use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;

mod bouyomi;
mod mirrativ;
mod types;
mod xml_writer;

use bouyomi::BouyomiClient;
use mirrativ::MirrativClient;
use xml_writer::CommentWriter;

#[derive(Debug, Parser)]
#[command(name = "mirrativ_comment_writer")]
#[command(about = "Fetch Mirrativ comments and append them to comment.xml")]
struct Args {
    /// Live URL / broadcast URL / live ID / user URL / user ID
    #[arg(value_name = "INPUT")]
    input: String,

    /// Path to comment.xml (HTML5コメジェネが参照するcomment.xml)
    #[arg(value_name = "COMMENT_XML")]
    comment_xml: PathBuf,

    /// Cookie header value (optional). Pass if配信がログイン必須の場合
    #[arg(long)]
    cookie: Option<String>,

    /// Maximum entries to keep before trimming (default: 1000)
    #[arg(long, default_value_t = 1000)]
    max_entries: usize,

    /// After trimming, keep this many latest items (default: 100)
    #[arg(long, default_value_t = 100)]
    keep_after_trim: usize,

    /// Also write join-room messages (t=3) into comment.xml
    #[arg(long, default_value_t = false)]
    include_join: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let bouyomi = BouyomiClient::new("127.0.0.1:50001".to_string());

    let writer = CommentWriter::new(&args.comment_xml, args.max_entries, args.keep_after_trim);
    let mirrativ = MirrativClient::new(args.cookie.clone())?;

    let live_id = mirrativ.resolve_live_id(&args.input).await?;
    println!("Resolved live_id: {live_id}");

    let initial = mirrativ.fetch_initial_comments(&live_id).await?;
    println!("Fetched {} initial comments", initial.len());
    // 初期コメントは書き込みのみ。読み上げは新規コメントのみ。
    for rec in &initial {
        writer.append(rec).await?;
    }

    println!("Starting websocket stream ...");
    mirrativ
        .stream_live_comments(
            &live_id,
            args.include_join,
            &writer,
            Some(&bouyomi),
            false,
        )
        .await?;

    Ok(())
}
