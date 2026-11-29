use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColorPalette {
    pub primary: &'static str,
    pub on_primary: &'static str,
    pub secondary: &'static str,
    pub on_secondary: &'static str,
    pub surface: &'static str,
    pub on_surface: &'static str,
    pub background: &'static str,
    pub on_background: &'static str,
    pub error: &'static str,
    pub on_error: &'static str,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShapeRadii {
    pub none: f32,
    pub sm: f32,
    pub md: f32,
    pub lg: f32,
    pub xl: f32,
    pub full: f32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShadowElevation {
    pub name: &'static str,
    pub offset_x: f32,
    pub offset_y: f32,
    pub blur_radius: f32,
    pub spread_radius: f32,
    pub color: &'static str,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AppTheme {
    pub active_scheme: &'static str,
    pub light: ColorPalette,
    pub dark: ColorPalette,
    pub shape: ShapeRadii,
    pub shadows: &'static [ShadowElevation],
}

pub const THEME: AppTheme = AppTheme {
    active_scheme: "dark",
    light: ColorPalette {
        primary: "#0061A4",
        on_primary: "#FFFFFF",
        secondary: "#535F70",
        on_secondary: "#FFFFFF",
        surface: "#FDFCFF",
        on_surface: "#1A1C1E",
        background: "#FDFCFF",
        on_background: "#1A1C1E",
        error: "#BA1A1A",
        on_error: "#FFFFFF",
    },
    dark: ColorPalette {
        primary: "#9ECAFF",
        on_primary: "#003258",
        secondary: "#BBC7DB",
        on_secondary: "#253140",
        surface: "#1A1C1E",
        on_surface: "#E2E2E6",
        background: "#1A1C1E",
        on_background: "#E2E2E6",
        error: "#FFB4AB",
        on_error: "#690005",
    },
    shape: ShapeRadii {
        none: 0.0,
        sm: 4.0,
        md: 8.0,
        lg: 12.0,
        xl: 16.0,
        full: 9999.0,
    },
    shadows: &[],
};

impl AppTheme {
    pub fn active_palette(&self) -> &'static ColorPalette {
        if self.active_scheme == "dark" {
            &THEME.dark
        } else {
            &THEME.light
        }
    }
}
