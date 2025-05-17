mod app;
mod network;
mod ui;
mod utils;

use app::RedisApp;
use eframe::NativeOptions;

fn main() -> eframe::Result<()> {
    let options = NativeOptions::default();
    eframe::run_native(
        "Cliente Redis",
        options,
        Box::new(|_cc| Box::new(RedisApp::default())),
    )
}
