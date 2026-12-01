use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AppScreen {
    Default,
}

impl Default for AppScreen {
    fn default() -> Self {
        AppScreen::Default
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum NavigationMessage {
    Navigate(AppScreen),
    PushScreen(AppScreen),
    PopScreen,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NavigationStack {
    pub current: AppScreen,
    history: VecDeque<AppScreen>,
}

impl NavigationStack {
    pub fn new(initial: AppScreen) -> Self {
        Self {
            current: initial,
            history: VecDeque::new(),
        }
    }

    pub fn navigate(&mut self, target: AppScreen) {
        self.history.clear();
        self.current = target;
    }

    pub fn push(&mut self, target: AppScreen) {
        self.history.push_back(self.current);
        self.current = target;
    }

    pub fn pop(&mut self) -> bool {
        if let Some(prev) = self.history.pop_back() {
            self.current = prev;
            true
        } else {
            false
        }
    }

    pub fn can_pop(&self) -> bool {
        !self.history.is_empty()
    }
}

impl Default for NavigationStack {
    fn default() -> Self {
        Self::new(AppScreen::default())
    }
}

pub fn route_egui_screen<F>(
    stack: &NavigationStack,
    ui: &mut egui::Ui,
    mut render_default: F,
) where F: FnMut(&mut egui::Ui) {
    match stack.current {
        _ => render_default(ui),
    }
}
