use crate::components::header_nodo::mostrar_encabezado;
use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::AppState;
use eframe::egui::{self, Context, Grid, ScrollArea, TextEdit};

pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        // mostrar_encabezado(ui, state);
        ui.heading("📊 Editor de planilla");

        // Botón para volver
        boton_volver_al_menu(ui, state);

        ui.separator();
        ui.label("Contenido de la planilla (editable):");

        // 🧠 Creamos un buffer de planilla solo para esta llamada
        let mut buffer_planilla: Vec<Vec<String>> = vec![vec![String::new(); 10]; 10];

        // Scroll horizontal y vertical
        ScrollArea::vertical().show(ui, |ui| {
            ScrollArea::horizontal().show(ui, |ui| {
                Grid::new("planilla_grid").striped(true).show(ui, |ui| {
                    for fila in 0..buffer_planilla.len() {
                        for col in 0..buffer_planilla[fila].len() {
                            let celda = &mut buffer_planilla[fila][col];
                            ui.add(TextEdit::singleline(celda).desired_width(60.0));
                        }
                        ui.end_row();
                    }
                });
            });
        });

        ui.separator();
        ui.label("⚠ Los cambios no se persisten todavía.");
    });
}
