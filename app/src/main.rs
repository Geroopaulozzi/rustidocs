mod app;
mod components;
mod state;
mod vistas;

fn main() -> Result<(), eframe::Error> {
    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Redis Cluster UI",
        options,
        Box::new(|_cc| Box::new(crate::app::AppUI::default())),
    )
}
