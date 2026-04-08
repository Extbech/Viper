use std::{
    fs::File,
    sync::{Arc, LazyLock},
};

use futures::{TryStreamExt, stream::FuturesUnordered};
use indicatif::{ProgressBar, ProgressStyle};
use reqwest::Client;
use serde_json::Value;
use tokio::sync::{Mutex, Semaphore};

static CLIENT: LazyLock<Client> = LazyLock::new(|| {
    Client::builder()
        .build()
        .expect("Failed to create reqwest client")
});

#[tokio::main]
async fn main() {
    let semaphore = Arc::new(Semaphore::new(5));
    let packages = load_packages().await;
    let total_packages = packages.len() as u64;
    let pb = setup_progress_bar(total_packages);

    let success = Arc::new(Mutex::new(Vec::with_capacity(packages.len())));
    let failed = Arc::new(Mutex::new(Vec::with_capacity(packages.len())));

    let handles = packages
        .into_iter()
        .map(|package| {
            let permit = semaphore.clone();
            let sc = success.clone();
            let fc = failed.clone();
            let pb = pb.clone();

            tokio::spawn(async move {
                let _permit = permit.acquire().await.unwrap();
                fetch_pypi_package_info(&CLIENT, package, sc, fc).await;
                drop(_permit);
                pb.inc(1);
            })
        })
        .collect::<FuturesUnordered<_>>();

    handles.try_collect::<()>().await.unwrap();

    pb.finish_with_message(format!("Finished fetching PyPi packages"));
}

async fn fetch_pypi_package_info(
    client: &Client,
    package: String,
    sc: Arc<Mutex<Vec<String>>>,
    fc: Arc<Mutex<Vec<String>>>,
) {
    match client
        .get(&format!("https://pypi.org/pypi/{}/json", package))
        .send()
        .await
    {
        Ok(response) => {
            if response.status().is_success() {
                sc.lock().await.push(
                    serde_json::from_str::<Value>(&response.text().await.unwrap())
                        .unwrap()
                        .to_string(),
                );
            } else {
                fc.lock().await.push(package);
            }
        }
        Err(_) => {
            fc.lock().await.push(package);
        }
    }
}

/// Reads csv file and loads pypi packages
async fn load_packages() -> Vec<String> {
    let file = File::open("top-pypi-packages.csv").expect("Failed to open packages.csv");
    let mut rdr = csv::Reader::from_reader(file);

    let mut packages = Vec::new();
    for result in rdr.records() {
        let record = result.expect("Failed to read record");
        let package_name = record
            .get(1)
            .expect("Failed to get package name")
            .to_string();
        packages.push(package_name);
    }

    packages
}

fn setup_progress_bar(total: u64) -> ProgressBar {
    let progress_bar = ProgressBar::new(total);
    progress_bar.set_style(
        ProgressStyle::with_template(
            "{spinner:.green} [{bar:40.cyan/blue}] {pos}/{len} {msg} {eta}",
        )
        .unwrap()
        .progress_chars("=>-"),
    );
    progress_bar.set_message("Fetching packages...");
    progress_bar
}
