use std::cell::Cell;

use slint::platform::WindowEvent as Input;
use slint::winit_030::winit::event::WindowEvent;
use slint::winit_030::winit::keyboard::{Key, KeyCode, ModifiersState, PhysicalKey};
use slint::winit_030::{EventResult, WinitWindowAccessor};

const COMMAND: ModifiersState = if cfg!(target_os = "macos") {
    ModifiersState::SUPER
} else {
    ModifiersState::CONTROL
};

fn latin(modifiers: ModifiersState, logical: &Key, physical: PhysicalKey) -> Option<&'static str> {
    let Key::Character(text) = logical else {
        return None;
    };
    if !modifiers.contains(COMMAND) || modifiers.alt_key() || text.is_ascii() {
        return None;
    }
    match physical {
        PhysicalKey::Code(KeyCode::KeyA) => Some("a"),
        PhysicalKey::Code(KeyCode::KeyC) => Some("c"),
        PhysicalKey::Code(KeyCode::KeyF) => Some("f"),
        PhysicalKey::Code(KeyCode::KeyV) => Some("v"),
        PhysicalKey::Code(KeyCode::KeyX) => Some("x"),
        PhysicalKey::Code(KeyCode::KeyY) => Some("y"),
        PhysicalKey::Code(KeyCode::KeyZ) => Some("z"),
        _ => None,
    }
}

pub fn bind(window: &slint::Window) {
    let modifiers = Cell::new(ModifiersState::empty());
    window.on_winit_window_event(move |window, event| match event {
        WindowEvent::ModifiersChanged(changed) => {
            modifiers.set(changed.state());
            EventResult::Propagate
        }
        WindowEvent::KeyboardInput {
            event,
            is_synthetic: false,
            ..
        } => {
            let Some(text) = latin(modifiers.get(), &event.logical_key, event.physical_key) else {
                return EventResult::Propagate;
            };
            let text = text.into();
            window.dispatch_event(match (event.state.is_pressed(), event.repeat) {
                (true, false) => Input::KeyPressed { text },
                (true, true) => Input::KeyPressRepeated { text },
                (false, _) => Input::KeyReleased { text },
            });
            EventResult::PreventDefault
        }
        _ => EventResult::Propagate,
    });
}

#[cfg(test)]
mod tests {
    use slint::winit_030::winit::keyboard::{Key, KeyCode, ModifiersState, NamedKey, PhysicalKey};

    use super::{COMMAND, latin};

    fn key(text: &str) -> Key {
        Key::Character(text.into())
    }

    fn pressed(modifiers: ModifiersState, text: &str, code: KeyCode) -> Option<&'static str> {
        latin(modifiers, &key(text), PhysicalKey::Code(code))
    }

    #[test]
    fn the_editing_keys_work_on_a_layout_without_latin_letters() {
        for (text, code, letter) in [
            ("\u{444}", KeyCode::KeyA, "a"),
            ("\u{441}", KeyCode::KeyC, "c"),
            ("\u{430}", KeyCode::KeyF, "f"),
            ("\u{43c}", KeyCode::KeyV, "v"),
            ("\u{447}", KeyCode::KeyX, "x"),
            ("\u{43d}", KeyCode::KeyY, "y"),
            ("\u{44f}", KeyCode::KeyZ, "z"),
            ("\u{42f}", KeyCode::KeyZ, "z"),
            ("\u{3bd}", KeyCode::KeyV, "v"),
            ("\u{5d4}", KeyCode::KeyV, "v"),
        ] {
            assert_eq!(pressed(COMMAND, text, code), Some(letter), "{text}");
            assert_eq!(
                pressed(COMMAND | ModifiersState::SHIFT, text, code),
                Some(letter),
                "{text} with Shift"
            );
        }
    }

    #[test]
    fn a_layout_with_latin_letters_is_left_alone() {
        for (text, code) in [
            ("v", KeyCode::KeyV),
            ("V", KeyCode::KeyV),
            ("a", KeyCode::KeyQ),
            ("q", KeyCode::KeyA),
            ("k", KeyCode::KeyV),
        ] {
            assert_eq!(pressed(COMMAND, text, code), None, "{text}");
        }
    }

    #[test]
    fn only_the_command_key_with_an_editing_key_is_changed() {
        let m = "\u{43c}";
        assert_eq!(pressed(ModifiersState::empty(), m, KeyCode::KeyV), None);
        assert_eq!(pressed(ModifiersState::SHIFT, m, KeyCode::KeyV), None);
        assert_eq!(
            pressed(COMMAND | ModifiersState::ALT, m, KeyCode::KeyV),
            None
        );
        assert_eq!(pressed(COMMAND, "\u{438}", KeyCode::KeyB), None);
        let named = Key::Named(NamedKey::Control);
        let physical = PhysicalKey::Code(KeyCode::KeyV);
        assert_eq!(latin(COMMAND, &named, physical), None);
    }
}
