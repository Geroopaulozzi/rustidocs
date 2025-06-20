mod app;
mod state;
mod vistas;
mod components;

fn main() -> Result<(), eframe::Error> {
    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "Redis Cluster UI",
        options,
        Box::new(|_cc| Box::new(crate::app::AppUI::default())),
    )
}
