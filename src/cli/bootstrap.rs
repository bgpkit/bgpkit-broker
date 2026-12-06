// https://spaces.bgpkit.org/broker/bgpkit_broker.sqlite3

use futures_util::StreamExt;
use indicatif::{ProgressBar, ProgressStyle};
use std::cmp::min;
use std::fs::File;
use std::io::Write;
use std::time::Duration;
use tracing::info;

/// A body that stops sending bytes fails instead of hanging: the connect timeout only
/// covers the handshake, and on a multi-gigabyte bootstrap file a dead stream looks
/// exactly like a slow one.
const READ_TIMEOUT: Duration = Duration::from_secs(120);

pub async fn download_file(url: &str, path: &str, silent: bool) -> Result<(), String> {
    info!("downloading bootstrap database file {} to {}", &url, &path);
    let client = reqwest::ClientBuilder::new()
        .user_agent("bgpkit-broker/3")
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(READ_TIMEOUT)
        .build()
        .map_err(|e| format!("Failed to create reqwest client: {e}"))?;

    // Reqwest setup
    let res = client
        .get(url)
        .send()
        .await
        .map_err(|e| format!("Failed to GET from '{}': {e}", url))?;
    let total_size = res
        .content_length()
        .ok_or(format!("Failed to get content length from '{}'", url))?;

    // Indicatif setup
    let pb = ProgressBar::new(total_size);
    let style = ProgressStyle::default_bar()
        .template("{msg}\n{spinner:.green} [{elapsed_precise}] [{wide_bar:.cyan/blue}] {bytes}/{total_bytes} ({bytes_per_sec}, {eta})")
        .map_err(|e| format!("Failed to create progress bar style: {}", e))?
        .progress_chars("#>-");
    pb.set_style(style);
    if !silent {
        pb.set_message(format!("Downloading {} to {}...", url, path));
    }

    // download chunks
    let mut file = File::create(path).or(Err(format!("Failed to create file '{}'", path)))?;
    let mut downloaded: u64 = 0;
    let mut stream = res.bytes_stream();

    while let Some(item) = stream.next().await {
        let chunk = item.map_err(|e| {
            format!(
                "Error while downloading '{}' ({}/{} bytes): {e}",
                url, downloaded, total_size
            )
        })?;
        file.write_all(&chunk)
            .or(Err(format!("Error while writing to file '{}'", path)))?;
        let new = min(downloaded + (chunk.len() as u64), total_size);
        downloaded = new;
        if !silent {
            pb.set_position(new);
        }
    }

    ensure_complete(downloaded, total_size, url)?;

    if !silent {
        pb.finish_with_message(format!("Downloading {} to {}... Done", url, path));
    }
    info!("bootstrap download finished");
    Ok(())
}

/// A body that ends early without an error still looks like a finished download to the
/// loop above, and every caller writes the file straight into a database. Compare the
/// byte count instead of trusting the stream to end on its own terms.
fn ensure_complete(downloaded: u64, expected: u64, url: &str) -> Result<(), String> {
    if downloaded == expected {
        Ok(())
    } else {
        Err(format!(
            "Download of '{}' stopped at {} of {} bytes",
            url, downloaded, expected
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::ensure_complete;

    #[test]
    fn complete_download_passes() {
        assert!(ensure_complete(4_377_702_400, 4_377_702_400, "u").is_ok());
    }

    #[test]
    fn truncated_download_is_an_error() {
        let result = ensure_complete(2_918_187_008, 4_377_702_400, "u");
        assert!(
            matches!(&result, Err(e) if e.contains("2918187008 of 4377702400")),
            "{result:?}"
        );
    }
}
