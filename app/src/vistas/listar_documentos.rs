use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::{AppState, Vista};
use common::documento::TipoDocumento;
use eframe::egui::{self, Context, ScrollArea};
use std::collections::{BTreeMap};

pub fn vista_listar_documentos(ctx: &Context, state: &mut AppState) {

    egui::CentralPanel::default().show(ctx, |ui| {
        ui.vertical_centered(|ui| {
            ui.heading("📚 Documentos disponibles");
            ui.add_space(8.0);

            if ui.button("➕ Crear nuevo documento").clicked() {
                state.vista_actual = Vista::CrearDoc;
                return;
            }
            ui.add_space(8.0);

            if ui.button("🔄 Refrescar lista").clicked() {
                if let Ok(mut cliente) = state.cliente.lock() {
                    match cliente.listar_documentos() {
                        Ok(lista) => {
                            println!("[DEBUG GUI] Documentos recibidos: {:?}", lista);
                            state.lista_documentos = lista
                                .into_iter()
                                .flat_map(|s| {
                                    s.split(',')
                                        .map(|item| item.trim().to_string())
                                        .collect::<Vec<String>>()
                                })
                                .filter(|s| !s.is_empty())
                                .collect();
                        }
                        Err(err) => cliente.log(&format!("Error listando docs: {}", err)),
                    }
                }
            }

            ui.add_space(12.0);

            if state.lista_documentos.is_empty() {
                ui.label("No se encontraron documentos.");
            } else {
                let documentos_por_tema = agrupar_por_tema(&state.lista_documentos);

                ScrollArea::vertical()
                    .max_height(400.0)
                    .show(ui, |ui| {
                        for (tema, docs) in &documentos_por_tema {
                            ui.group(|ui| {
                                ui.label(format!("📂 Tema: {}", tema));
                                ui.add_space(4.0);

                                for nombre_solo in docs {
                                    let nombre_completo = format!("{}:{}", tema, nombre_solo);

                                    ui.horizontal(|ui| {
                                        if ui.button("📄").clicked() {
                                            let partes: Vec<&str> = nombre_completo.splitn(2, ':').collect();
                                            if partes.len() == 2 {
                                                state.tema = partes[0].to_string();
                                                state.nombre_documento = partes[1].to_string();
                                            } else {
                                                state.tema = "(sin tema)".to_string();
                                                state.nombre_documento = nombre_completo.clone();
                                            }

                                            if let Ok(mut cliente) = state.cliente.lock() {
                                                if let Err(err) = cliente.abrir_documento(&nombre_completo) {
                                                    cliente.log(&format!("Error al abrir '{}': {}", nombre_completo, err));
                                                    return;
                                                }

                                                let tipo_opt = {
                                                    let doc_guard = cliente.documento_actual.lock().ok();
                                                    doc_guard.and_then(|opt| opt.as_ref().map(|doc| doc.tipo_documento))
                                                };

                                                state.documento_activo = true;
                                                state.vista_actual = match tipo_opt {
                                                    Some(TipoDocumento::Texto) => Vista::EditorTxt,
                                                    Some(TipoDocumento::Planilla) => Vista::EditorPlanilla,
                                                    None => {
                                                        cliente.log("⚠️ No se pudo determinar el tipo de documento");
                                                        return;
                                                    }
                                                };
                                            }
                                        }

                                        ui.label(nombre_solo);
                                    });

                                    ui.separator();
                                }
                            });

                            ui.add_space(12.0);
                        }
                    });
            }

            ui.add_space(16.0);
            boton_volver_al_menu(ui, state);
        });
    });
}

fn agrupar_por_tema(docs: &[String]) -> BTreeMap<String, Vec<String>> {
    let mut mapa: BTreeMap<String, Vec<String>> = BTreeMap::new();

    for doc in docs {
        let partes: Vec<&str> = doc.splitn(2, ':').collect();
        let (tema, nombre) = if partes.len() == 2 {
            (partes[0].to_string(), partes[1].to_string())
        } else {
            ("(sin tema)".to_string(), doc.clone())
        };

        mapa.entry(tema).or_default().push(nombre);
    }

    mapa
}

