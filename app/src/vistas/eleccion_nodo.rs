// use crate::components::header_nodo::mostrar_encabezado;
use crate::state::{AppState, Vista};
use common::nodo_utils::cargar_nodos_master;
use egui::Context;

pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        // mostrar_encabezado(ui, state);

        ui.heading("Conectar a un nodo master");

        let masters = cargar_nodos_master();

        if masters.is_empty() {
            ui.label("No se encontraron nodos master disponibles.");
        } else {
            for (id, ip) in masters {
                if ui.button(format!("Conectar a {}", id)).clicked() {
                    if let Ok(mut cliente) = state.cliente.lock() {
                        if cliente.conectar_a_nodo(&ip) {
                            state.nodo_conectado = Some(id);
                            state.vista_actual = Vista::Modo;
                        } else {
                            ui.label(format!("❌ Error al conectar con {}", ip));
                        }
                    } else {
                        ui.label("❌ No se pudo acceder al cliente.");
                    }
                }
            }
        }
    });
}
