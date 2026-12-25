use crate::{
    app::components::{
        convert_bool_to_chip_style, make_translated_header_callback, AppIcon, BatchInputContentView, Chip,
        EpgConfigView, HideContent, IconButton, InputHeaders, InputOptions, InputTypeView, RevealContent,
        StatusContext, Table, TableDefinition,
    },
    html_if,
    i18n::use_translation,
};
use shared::{
    model::{ConfigInputAliasDto, ConfigInputDto, InputAccountSlotDto, SortOrder},
    utils::{current_time_secs, unix_ts_to_str},
};
use std::{
    collections::{BTreeMap, HashSet},
    rc::Rc,
    sync::Arc,
};
use yew::prelude::*;

crate::app::components::define_table_columns! {
    enum InputColumn {
        Enabled => ("enabled", "LABEL.ENABLED"),
        Name => ("name", "LABEL.NAME") { can_hide: false },
        ConnectionsInUse => ("connections_in_use", "LABEL.CONNECTIONS_IN_USE"),
        InputType => ("input_type", "LABEL.INPUT_TYPE"),
        Url => ("url", "LABEL.URL"),
        Username => ("username", "LABEL.USERNAME"),
        Password => ("password", "LABEL.PASSWORD"),
        Persist => ("persist", "LABEL.PERSIST"),
        Options => ("options", "LABEL.OPTIONS"),
        Priority => ("priority", "LABEL.PRIORITY"),
        MaxConnections => ("max_connections", "LABEL.MAX_CONNECTIONS"),
        Method => ("method", "LABEL.METHOD"),
        Epg => ("epg", "LABEL.EPG"),
        Headers => ("headers", "LABEL.HEADERS"),
        Provider => ("provider", "LABEL.PROVIDER"),
        ExpDate => ("exp_date", "LABEL.EXP_DATE"),
    }
}

#[derive(Clone, PartialEq)]
pub enum InputRow {
    Input(Rc<ConfigInputDto>),
    Alias(Rc<ConfigInputAliasDto>, Rc<ConfigInputDto>),
}

#[derive(Properties, PartialEq, Clone)]
pub struct InputTableProps {
    pub inputs: Option<Vec<Rc<InputRow>>>,
}

/// The rows to show: the alias rows of a collapsed input are hidden, and the input's own row stays.
pub fn visible_input_rows(rows: &[Rc<InputRow>], collapsed: &HashSet<u16>) -> Vec<Rc<InputRow>> {
    rows.iter()
        .filter(|row| match row.as_ref() {
            InputRow::Alias(_, parent) => !collapsed.contains(&parent.id),
            InputRow::Input(_) => true,
        })
        .cloned()
        .collect()
}

/// `used / limit` over `slots`. Only usable accounts add to the limit, a disabled or expired one
/// takes no new streams; its running streams still count as used. A usable account with the limit
/// `0` is unlimited and makes the sum unlimited.
fn connections_label<'a>(
    slots: impl Iterator<Item = InputAccountSlotDto<'a>>,
    connections: &BTreeMap<Arc<str>, usize>,
    now_secs: i64,
) -> String {
    let (mut used, mut limit, mut usable, mut unlimited) = (0_usize, 0_usize, false, false);
    for slot in slots {
        used += connections.get(slot.name).copied().unwrap_or(0);
        if slot.is_usable_at(now_secs) {
            usable = true;
            unlimited |= slot.max_connections == 0;
            limit += usize::from(slot.max_connections);
        }
    }
    if unlimited {
        format!("{used} / ∞")
    } else if usable || used > 0 {
        format!("{used} / {limit}")
    } else {
        "-".to_string()
    }
}

#[component]
pub fn InputTable(props: &InputTableProps) -> Html {
    let translate = use_translation();
    let columns = use_memo((), |()| InputColumn::columns());
    // Live counts per account name; `None` until the server status arrived.
    let connections = use_context::<StatusContext>()
        .and_then(|ctx| ctx.status)
        .map(|status| status.active_provider_connections.clone().unwrap_or_default());
    let collapsed = use_state(HashSet::<u16>::new);
    let toggle_collapse = {
        let collapsed = collapsed.clone();
        Callback::from(move |input_id: u16| {
            let mut next = (*collapsed).clone();
            if !next.insert(input_id) {
                next.remove(&input_id);
            }
            collapsed.set(next);
        })
    };
    let collapsed_set = (*collapsed).clone();

    let render_header_cell = make_translated_header_callback(translate.clone(), |index| {
        InputColumn::from_index(index).map(InputColumn::header_label)
    });

    let render_data_cell = {
        let translator = translate.clone();
        let collapsed_set = collapsed_set.clone();
        let toggle_collapse = toggle_collapse.clone();
        let connections = connections.clone();
        let now_secs = i64::try_from(current_time_secs()).unwrap_or(i64::MAX);
        Callback::<(usize, usize, Rc<InputRow>), Html>::from(move |(_row, col, input): (usize, usize, Rc<InputRow>)| {
            match &*input {
                InputRow::Input(dto) => match InputColumn::from_index(col) {
                    Some(InputColumn::Enabled) => html! { <Chip class={ convert_bool_to_chip_style(dto.enabled) }
                    label={if dto.enabled {translator.t("LABEL.ACTIVE")} else { translator.t("LABEL.DISABLED")} }
                     /> },
                    Some(InputColumn::Name) => {
                        if dto.aliases.as_ref().is_none_or(Vec::is_empty) {
                            html! { dto.name.as_ref() }
                        } else {
                            let input_id = dto.id;
                            let is_collapsed = collapsed_set.contains(&input_id);
                            let aliases_label_key =
                                if is_collapsed { "LABEL.EXPAND_ALIASES" } else { "LABEL.COLLAPSE_ALIASES" };
                            let aliases_label = translator.t(aliases_label_key).replace("{name}", dto.name.as_ref());
                            let toggle = toggle_collapse.clone();
                            let slots: Vec<_> = dto.account_slots().collect();
                            let enabled_slots = slots.iter().filter(|slot| slot.enabled).count();
                            html! {
                                <div class="tp__input-table__pool-header">
                                    <IconButton
                                        name="toggle_pool"
                                        icon={if is_collapsed { "ChevronRight" } else { "ChevronDown" }}
                                        hint={aliases_label.clone()}
                                        aria_label={Some(aliases_label)}
                                        aria_expanded={Some(!is_collapsed)}
                                        onclick={Callback::from(move |(_name, event): (String, MouseEvent)| {
                                            event.stop_propagation();
                                            toggle.emit(input_id);
                                        })}
                                    />
                                    <span>{ dto.name.as_ref() }</span>
                                    <Chip class="alias" label={format!("{enabled_slots}/{}", slots.len())} />
                                </div>
                            }
                        }
                    }
                    Some(InputColumn::ConnectionsInUse) => match connections.as_ref() {
                        Some(connections) if !dto.input_type.is_staged() => {
                            let total = connections_label(dto.account_slots(), connections, now_secs);
                            if dto.aliases.as_ref().is_none_or(Vec::is_empty) {
                                html! { total }
                            } else {
                                let own = connections_label(dto.account_slots().take(1), connections, now_secs);
                                html! {
                                    <div class="tp__input-table__connections">
                                        <strong>{ total }</strong>
                                        <small>{ format!("{}: {own}", translator.t("LABEL.MAIN_LOGIN")) }</small>
                                    </div>
                                }
                            }
                        }
                        _ => html! {},
                    },
                    Some(InputColumn::InputType) => html! { <InputTypeView input_type={dto.input_type}/> },
                    Some(InputColumn::Url) => html! { if dto.input_type.is_batch() {
                        <RevealContent preview={html!{dto.url.as_str()}}><BatchInputContentView input={ dto.clone() } /></RevealContent>
                        } else {
                          {dto.url.as_str()}
                        }
                    },
                    Some(InputColumn::Username) => dto.username.as_ref().map_or_else(|| html! {}, |u| html! {u}),
                    Some(InputColumn::Password) => dto
                        .password
                        .as_ref()
                        .map_or_else(|| html! {}, |pwd| html! { <HideContent content={pwd.clone()}></HideContent>}),
                    Some(InputColumn::Persist) => dto.persist.as_ref().map_or_else(|| html! {}, |p| html! {p}),
                    Some(InputColumn::Options) => {
                        html! { <RevealContent preview={ html!{translator.t("LABEL.SETTINGS")}}><InputOptions input={dto.clone()} /></RevealContent> }
                    }
                    Some(InputColumn::Priority) => html_if!(!dto.input_type.is_staged(), { dto.priority.to_string() }),
                    Some(InputColumn::MaxConnections) => {
                        html_if!(!dto.input_type.is_staged(), { dto.max_connections.to_string() })
                    }
                    Some(InputColumn::Method) => html! { dto.method.to_string() },
                    Some(InputColumn::Epg) => html_if!(dto.epg.is_some(),
                                 { <RevealContent preview={ html!{ dto.epg.as_ref().map_or_else(|| html!{}, |e| html! {
                                      <Chip class={if e.smart_match.is_some() {"active"} else { "" }}
                                       label={ if e.smart_match.is_some() {translator.t("LABEL.SMART_EPG")} else { translator.t("LABEL.DEFAULT_EPG")}}
                                       />
                                   })}}>
                                      <EpgConfigView epg={ dto.epg.clone() } />
                                   </RevealContent> }),
                    Some(InputColumn::Headers) => {
                        html! { <RevealContent preview={ html!{ dto.headers.iter().next().map_or_else(String::new, |(key, value)| format!("{key}: {value}")) } }>
                            <InputHeaders headers={dto.headers.clone()} />
                        </RevealContent> }
                    }
                    Some(InputColumn::Provider) => dto
                        .staged
                        .as_ref()
                        .and_then(|staged| staged.for_input.as_ref())
                        .map_or_else(|| html! {}, |provider| html! { provider.as_ref() }),
                    Some(InputColumn::ExpDate) => dto
                        .exp_date
                        .as_ref()
                        .and_then(|ts| unix_ts_to_str(*ts))
                        .map_or_else(|| html! { <AppIcon name="Unlimited" /> }, |s| html! { { s } }),
                    _ => html! {""},
                },
                InputRow::Alias(alias, dto) => match InputColumn::from_index(col) {
                    Some(InputColumn::Enabled) => html! {
                        <Chip class={format!("{} tp__input-table__alias", convert_bool_to_chip_style(alias.enabled).map_or("alias", |s| if s == "active" { "alias" } else {"inactive"} )) }
                         label={if alias.enabled {translator.t("LABEL.ALIAS")} else { translator.t("LABEL.DISABLED")} }
                          />
                    },
                    Some(InputColumn::Name) => html! {
                        <span class="tp__input-table__alias-name">{ alias.name.as_ref() }</span>
                    },
                    Some(InputColumn::ConnectionsInUse) => connections.as_ref().map_or_else(
                        || html! {},
                        |connections| {
                            let slots = dto.account_slots().filter(|slot| !slot.is_root && *slot.name == alias.name);
                            html! { connections_label(slots, connections, now_secs) }
                        },
                    ),
                    Some(InputColumn::Url) => html! { alias.url.as_str() },
                    Some(InputColumn::Username) => alias.username.as_ref().map_or_else(|| html! {}, |u| html! {u}),
                    Some(InputColumn::Password) => alias
                        .password
                        .as_ref()
                        .map_or_else(|| html! {}, |pwd| html! { <HideContent content={pwd.clone()}></HideContent>}),
                    Some(InputColumn::Priority) => html! { alias.priority.to_string() },
                    Some(InputColumn::MaxConnections) => html! { alias.max_connections.to_string() },
                    Some(InputColumn::ExpDate) => alias
                        .exp_date
                        .as_ref()
                        .and_then(|ts| unix_ts_to_str(*ts))
                        .map_or_else(|| html! { <AppIcon name="Unlimited" /> }, |s| html! { { s } }),
                    _ => html! {},
                },
            }
        })
    };

    let on_sort = Callback::<Option<(usize, SortOrder)>, ()>::from(move |_args| {});

    let table_definition = {
        let columns = columns.clone();
        let render_header_cell_cb = render_header_cell.clone();
        let render_data_cell_cb = render_data_cell.clone();

        let on_sort = on_sort.clone();

        use_memo((props.inputs.clone(), collapsed_set.clone(), connections), |(inputs, collapsed, _)| {
            let list = visible_input_rows(inputs.as_deref().unwrap_or_default(), collapsed);
            {
                Rc::new(TableDefinition::<InputRow> {
                    table_id: "playlist.inputs".into(),
                    columns: columns.clone(),
                    row_key: Callback::from(|(_, item): (usize, Rc<InputRow>)| match item.as_ref() {
                        InputRow::Input(input) => format!("input:{}", input.id).into(),
                        InputRow::Alias(alias, _) => format!("alias:{}", alias.id).into(),
                    }),
                    items: if list.is_empty() { None } else { Some(Rc::new(list.clone())) },

                    on_sort,
                    render_header_cell: render_header_cell_cb,
                    render_data_cell: render_data_cell_cb,
                })
            }
        })
    };

    html! {
        <div class="tp__input-table">
          {
              html! { <Table::<InputRow> definition={(*table_definition).clone()} /> }
          }
        </div>
    }
}

#[cfg(test)]
#[path = "input_table.test.rs"]
mod tests;
