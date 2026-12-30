//! A text box for report output, sized to its longest row.
//!
//! Topic names go up to 249 characters, so a fixed box width cannot hold
//! them (issue #285).

/// Narrowest box, borders excluded.
const MIN_INNER_WIDTH: usize = 70;

enum Line {
    Title(String),
    Text(String),
    /// `╠═══╣`
    Rule,
    /// `╟───╢`
    ThinRule,
    Row(Vec<String>),
    /// `╠═══╪═══╣`, between a table's header and its rows.
    TableRule,
}

/// Collects lines, then renders them all to one width. Every table in a box
/// must have the same number of columns; they share their column widths.
#[derive(Default)]
pub struct TextBox {
    lines: Vec<Line>,
}

impl TextBox {
    /// A box whose first section holds only `title`, centred.
    pub fn new(title: &str) -> Self {
        let mut this = Self::default();
        this.lines.push(Line::Title(title.to_string()));
        this
    }

    /// Start a section headed by `title`, centred between rules.
    pub fn section(&mut self, title: &str) {
        self.rule();
        self.lines.push(Line::Title(title.to_string()));
        self.rule();
    }

    pub fn text(&mut self, text: impl Into<String>) {
        self.lines.push(Line::Text(text.into()));
    }

    pub fn rule(&mut self) {
        self.lines.push(Line::Rule);
    }

    pub fn thin_rule(&mut self) {
        self.lines.push(Line::ThinRule);
    }

    pub fn table<const N: usize>(
        &mut self,
        header: [&str; N],
        rows: impl IntoIterator<Item = [String; N]>,
    ) {
        self.lines
            .push(Line::Row(header.map(str::to_string).to_vec()));
        self.lines.push(Line::TableRule);
        self.lines
            .extend(rows.into_iter().map(|row| Line::Row(row.to_vec())));
    }

    pub fn print(&self) {
        for line in self.render() {
            println!("{line}");
        }
    }

    fn render(&self) -> Vec<String> {
        let mut columns: Vec<usize> = Vec::new();
        let mut inner = MIN_INNER_WIDTH;
        for line in &self.lines {
            match line {
                Line::Title(text) | Line::Text(text) => inner = inner.max(width(text) + 2),
                Line::Row(cells) => {
                    columns.resize(columns.len().max(cells.len()), 0);
                    for (column, cell) in columns.iter_mut().zip(cells) {
                        *column = (*column).max(width(cell));
                    }
                }
                Line::Rule | Line::ThinRule | Line::TableRule => {}
            }
        }
        // Each cell has a space on both sides; `│` separates the cells.
        let table = |columns: &[usize]| columns.iter().map(|c| c + 3).sum::<usize>();
        inner = inner.max(table(&columns).saturating_sub(1));
        // The last column takes up what the table leaves free.
        let free = (inner + 1).saturating_sub(table(&columns));
        if let Some(last) = columns.last_mut() {
            *last += free;
        }

        let mut out = vec![format!("╔{}╗", "═".repeat(inner))];
        out.extend(self.lines.iter().map(|line| match line {
            Line::Title(text) => format!("║{text:^inner$}║"),
            Line::Text(text) => format!("║ {text:<w$} ║", w = inner - 2),
            Line::Rule => format!("╠{}╣", "═".repeat(inner)),
            Line::ThinRule => format!("╟{}╢", "─".repeat(inner)),
            Line::Row(cells) => {
                let cells: Vec<_> = cells
                    .iter()
                    .zip(&columns)
                    .map(|(cell, w)| format!(" {cell:<w$} "))
                    .collect();
                format!("║{}║", cells.join("│"))
            }
            Line::TableRule => {
                let cells: Vec<_> = columns.iter().map(|w| "═".repeat(w + 2)).collect();
                format!("╠{}╣", cells.join("╪"))
            }
        }));
        out.push(format!("╚{}╝", "═".repeat(inner)));
        out
    }
}

fn width(text: &str) -> usize {
    text.chars().count()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn widths(lines: &[String]) -> Vec<usize> {
        let mut widths: Vec<_> = lines.iter().map(|l| width(l)).collect();
        widths.dedup();
        widths
    }

    #[test]
    fn narrow_content_fills_the_minimum_width() {
        let mut b = TextBox::new("TITLE");
        b.rule();
        b.table(["a", "b"], [["1".into(), "2".into()]]);
        assert_eq!(widths(&b.render()), [MIN_INNER_WIDTH + 2]);
    }

    #[test]
    fn a_long_cell_text_or_title_widens_every_line() {
        for (title, text, cell) in [(200, 1, 1), (1, 200, 1), (1, 1, 200)] {
            let mut b = TextBox::new(&"t".repeat(title));
            b.section("SECTION");
            b.text("x".repeat(text));
            b.thin_rule();
            b.table(["a", "b"], [["1".into(), "c".repeat(cell)]]);
            b.table(["a", "b"], [["long first column".into(), "2".into()]]);
            let lines = b.render();
            assert_eq!(widths(&lines).len(), 1, "{lines:#?}");
            // Both tables share their column positions.
            let separators: Vec<_> = lines
                .iter()
                .filter_map(|l| l.chars().position(|c| "│╪".contains(c)))
                .collect();
            assert_eq!(separators.len(), 6);
            assert!(separators.iter().all(|s| *s == separators[0]));
        }
    }
}
