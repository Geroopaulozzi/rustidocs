use egui::Context;
use crate::state::{AppState, Vista};
use crate::components::header_nodo::mostrar_encabezado;

pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        mostrar_encabezado(ui, state);

        ui.heading("Conectar a un nodo master");

        for (id, ip) in [("master1", "127.0.0.1:7000"), ("master2", "127.0.0.1:7003"), ("master3", "127.0.0.1:7006")] {
            if ui.button(format!("Conectar a {}", id)).clicked() {
                if state.cliente.conectar_a_nodo(ip){
                    state.nodo_conectado = Some(id.to_string());
                    state.vista_actual = Vista::Modo;
                } else {
                    ui.label("Error al conectar");
                }
            }
        }
    });
}