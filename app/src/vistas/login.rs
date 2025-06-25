use crate::components::header_nodo::mostrar_encabezado;
use crate::state::AppState;
use egui::Context;

pub fn mostrar_login(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        mostrar_encabezado(ui, state);

        ui.vertical_centered_justified(|ui| {
            ui.heading("🔐 Inicio de sesión");
            ui.add_space(20.0);

            egui::Grid::new("login_grid")
                .num_columns(2)
                .spacing([20.0, 10.0])
                .min_col_width(80.0)
                .show(ui, |ui| {
                    ui.label("Usuario:");
                    ui.text_edit_singleline(&mut state.username);
                    ui.end_row();

                    ui.label("Contraseña:");
                    ui.add(egui::TextEdit::singleline(&mut state.password).password(true));
                    ui.end_row();
                });

            ui.add_space(20.0);

            ui.vertical_centered_justified(|ui| {
                if ui.button("Iniciar sesión").clicked() {
                    let usuario = state.username.trim();
                    let contrasena = state.password.trim();

                    if usuario.is_empty() || contrasena.is_empty() {
                        state.login_error = Some("Campos vacíos".into());
                    } else {
                        let mut can_connect = false;
                        if let Ok(mut cliente) = state.cliente.lock() {
                            cliente.user = Some(usuario.to_string());
                            cliente.password = Some(contrasena.to_string());
                            can_connect = true;
                        }
                        if can_connect {
                            state.conectar_automaticamente();
                        }
                    }
                }
            });

            // Mensaje de error
            if let Some(error) = &state.login_error {
                ui.add_space(10.0);
                ui.colored_label(egui::Color32::RED, error);
            }
        });
    });
}
