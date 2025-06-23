use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::AppState;
use eframe::egui::{self, Context, Grid, ScrollArea, TextEdit};

/// Muestra la vista del editor de planillas en la interfaz gráfica.
///
/// Esta vista permite al usuario interactuar con una grilla editable de 10x10,
/// simulando una planilla (hoja de cálculo) simple. Cada celda puede editarse individualmente,
/// pero los cambios no se almacenan ni sincronizan por ahora.
///
/// Actualmente, los datos se almacenan en un buffer temporal local (`buffer_planilla`)
/// que se reinicia en cada renderizado. Se indica explícitamente que los cambios no persisten.
///
/// # Comportamiento
/// - Muestra encabezado y botón para volver al menú.
/// - Renderiza una grilla de 10x10 celdas (`TextEdit`) dentro de scroll horizontal y vertical.
/// - Muestra un mensaje de advertencia al pie: "Los cambios no se persisten todavía".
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
                    for fila in buffer_planilla.iter_mut() {
                        for celda in fila.iter_mut() {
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
