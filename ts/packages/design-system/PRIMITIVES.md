# Primitives: what to build a console page from

<!-- Written from primitives.json by `node scripts/lint-design-system.mjs --write-table`, run from `ts/`. Change primitives.json, not this file. -->

Find what the page needs in the first column and use the component beside it. A raw
element or a hand-built control in its place fails the design-system check, and the
check's message names the same component. The rules for how a page is laid out are in
[`DESIGN.md`](DESIGN.md).

| Need | Component | Import from | How | When not to use it |
|------|-----------|-------------|-----|--------------------|
| A labelled field | `FormField` | `@antfly/design-system/console` | Give it `label`, and optionally `description` and `error`. Its child is the control. | Not for a checkbox or a switch, whose label sits beside it: use `Label`. |
| A label beside a checkbox, a radio item or a switch | `Label` | `@antfly/design-system` | Tie it to the control with `htmlFor`. | Not for a label over a control: use `FormField`. |
| A text or number input | `Input`, `Textarea` | `@antfly/design-system` | `Input` for one line, with `type="number"` for a number. `Textarea` for several lines. | Not for a secret, and not for a value chosen from a known set. |
| A password or secret input | `HiddenValueField` | `@antfly/design-system/console` | The value is hidden as it is typed, with a labelled checkbox to show it. | Not for a secret that is shown once after it is made: use `SecretRevealDialog`. |
| Choosing one of a few | `RadioGroup`, `RadioGroupItem`, `ToggleGroup`, `ToggleGroupItem` | `@antfly/design-system` | `RadioGroup` in a form. `ToggleGroup` with `type="single"` for a view switch. | Not past about five choices: use `Select`. |
| Choosing one of many | `Select`, `SelectTrigger`, `SelectValue`, `SelectContent`, `SelectItem` | `@antfly/design-system` | The trigger takes the field's `id` from `FormField`. | Not for two or three choices that fit on a line: use `RadioGroup`. |
| Choosing several | `Checkbox`, `MultiSelect`, `StepChecklist` | `Checkbox`: `@antfly/design-system`; `MultiSelect`: `@antfly/design-system`; `StepChecklist`: `@antfly/design-system/console` | `Checkbox` rows for a short list, `MultiSelect` for a long one, `StepChecklist` in a create step. | Not for one yes or no setting: use `Switch`. |
| A switch | `Switch` | `@antfly/design-system` | For a setting that is on or off and takes effect as a value of the form. | Not for an action that runs at once: use `Button`. |
| A slider | `Slider` | `@antfly/design-system` | For a number in a known range where the position matters more than the digits. | Not for a number a person needs to type exactly: use `Input` with `type="number"`. |
| A button | `Button` | `@antfly/design-system` | Pick a `variant` and a `size`. An icon button takes an `aria-label`. | Not for moving to another address: use a link. |
| A link styled as a button | `Button`, `ConsoleLink` | `Button`: `@antfly/design-system`; `ConsoleLink`: `@antfly/design-system/console` | `<Button asChild>` around a `ConsoleLink`, so it is a link to a browser and a button to the eye. | Not for something that changes data: that is a `Button`. |
| A menu of actions | `DropdownMenu`, `DropdownMenuTrigger`, `DropdownMenuContent`, `DropdownMenuItem` | `@antfly/design-system` | A page template draws its own menu from `menu` actions. Use this for a menu inside a section. | Not for a single action: use a plain `Button` with its own name. |
| A table of records | `RecordsTable` | `@antfly/design-system/console` | Rows that have no page of their own: requests, events, permissions. `Table` and its parts from `@antfly/design-system` are for a small table of values inside a result. | Not for rows that open a page: use `LinkTable`. |
| A table of links | `LinkTable` | `@antfly/design-system/console` | One row per object, and the whole row opens the object's page. | Not for rows with nothing behind them: use `RecordsTable`. |
| Code or JSON with a copy button | `CodeValue` | `@antfly/design-system/console` | Any text a person reads as data: a plan, a filter, a document, a server's message. | Not for a short identifier in a line of facts: use `CopyValue`. |
| Code or JSON without a copy button | `CodeBlock`, `CodeBlockContent`, `HighlightedCodeBlock` | `@antfly/design-system` | `CodeBlock` with `CodeBlockContent` for plain text, `HighlightedCodeBlock` for syntax colors. | Not for a value a person will paste somewhere: use `CodeValue`. |
| An inline copyable value | `CopyValue` | `@antfly/design-system/console` | An ID, an address, a name or a version, shown in its line with a copy control. | Not for more than one line of text: use `CodeValue`. |
| A status | `StatusLabel`, `StatusDot` | `StatusLabel`: `@antfly/design-system/console`; `StatusDot`: `@antfly/design-system` | `StatusLabel` is the dot with its word. `StatusDot` alone is for a legend or a tight row that names the status elsewhere. | Not for a category that is not a state: write it as plain text. |
| A count or a fact | `Facts`, `Fact` | `@antfly/design-system/console` | On a detail page. A workbench result takes its count and facts as `ran`. | Not for a list of objects: use a table. |
| A notice | `Alert`, `AlertTitle`, `AlertDescription`, `DetailAlert`, `Unavailable` | `Alert`: `@antfly/design-system`; `AlertTitle`: `@antfly/design-system`; `AlertDescription`: `@antfly/design-system`; `DetailAlert`: `@antfly/design-system/console`; `Unavailable`: `@antfly/design-system/console` | `DetailAlert` is the one alert of a detail page. `Unavailable` is the line beside a disabled control saying who can use it. | Not for something that just happened because of a click: use a toast. |
| An error with a retry | `PageError` | `@antfly/design-system/console` | In place of the content that failed. A workbench result takes the same as `error`. | Not for a field's own mistake: give `FormField` an `error`. |
| A confirmation | `ConfirmDialog` | `@antfly/design-system/console` | Before an action that cannot be undone. It names the object and what is lost. | Not for an action that can be undone or repeated safely. |
| A collapsible group | `Collapsible`, `CollapsibleTrigger`, `CollapsibleContent` | `@antfly/design-system` | The trigger is a `Button` through `asChild`. `Accordion` is for several groups of which one is open. | Not for hiding what most people need: show it. |
| A chat turn | `Message`, `MessageContent` | `@antfly/design-system` | `WorkbenchPage` with the `conversation` layout draws turns from its `turns`. | Not for a log of events: use `Activity` or `Log`. |
| A scroll region that follows new content | `MessageScroller`, `MessageScrollerProvider`, `MessageScrollerViewport`, `MessageScrollerContent`, `MessageScrollerItem` | `@antfly/design-system` | It stays at the end while content arrives and stops following when a person scrolls up. | Not for a region that only scrolls: use `ScrollArea`. |
| Highlighted spans in a text | `HighlightedText` | `@antfly/design-system/console` | Give it `text`, `spans` as character offsets, and `noun`. Labelled spans get a legend. | Not for syntax colors in code: use `HighlightedCodeBlock`. |
| A chart | `Charts`, `Chart` | `@antfly/design-system/console` | Series over time on a detail page, with the values as a table. `ChartContainer` from `@antfly/design-system` frames a chart drawn with Recharts. | Not for one number: use a fact. |
| A progress or score bar | `Progress` | `@antfly/design-system` | `value` is 0 to 100. Give it an `aria-label` and show the number beside it. | Not for work of unknown length: use `Spinner`. |
| A skeleton | `Skeleton`, `PageSkeleton`, `TableSkeleton` | `Skeleton`: `@antfly/design-system`; `PageSkeleton`: `@antfly/design-system/console`; `TableSkeleton`: `@antfly/design-system/console` | Each page type has its own (`ListPageSkeleton` and the rest) in `@antfly/design-system/console`. | Not for a request a person started with a button: show the button as working. |
| An empty state | `ListEmpty`, `EmptyState` | `ListEmpty`: `@antfly/design-system/console`; `EmptyState`: `@antfly/design-system` | `ListEmpty` inside a list or a section, with the one action that fills it. `EmptyState` for a whole region. | Not for a filter that matched nothing: say so in a line and offer to clear the filter. |
| A toast | `toast`, `Toaster` | `@antfly/design-system` | Call `toast` after an action succeeds. `Toaster` is mounted once by the shell. | Not for an error a person must act on: show it where the action was. |

## No primitive yet

These needs have no component. Build the component in the design system before a page
needs it a second time.

| Need | Until there is one |
|------|--------------------|
| A field that searches a long list as a person types (a combobox) | Use `Select` for a list that fits, or compose `Popover` with `Command` in the design system and export it. |
| A legend swatch in a color computed from data | Pass the color as a CSS custom property and paint with a class that reads it. `StatusDot` covers the five status colors only. |
| A drawn bar whose length is a share of a total, outside a chart | `Progress` covers one value from 0 to 100. Segmented or stacked bars set a computed width in `style`. |

## What the check fails

The check reads JSX in the paths a workspace gives it. `README.md` says how to run it.

| Rule | Fails | Allows | Use instead |
|------|-------|--------|-------------|
| `raw-element` | A raw `input`, `textarea`, `select`, `button`, `label`, `table`, `thead`, `tbody`, `tfoot`, `tr`, `td`, `th`, `pre`, `details`, `summary`, `dialog`, `progress` or `meter`, written as a JSX tag, made with `React.createElement` or `createElement`, held in a name used as a tag (`const Tag = "button"` then `<Tag>`, or a prop default such as `{ as: Tag = "button" }`), or given to an `as` prop (`as="button"`). | Every other element, including all SVG drawing elements. `document.createElement` is not read. | `Input`, `FormField`, `Slider`, `HiddenValueField`, `Select`, `Button`, `Label`, `RecordsTable`, `LinkTable`, `CodeValue`, `CodeBlock`, `Collapsible`, `ConfirmDialog`, `Progress` |
| `field-wrapper` | An element whose direct children are a `Label` or a `FieldLabel` and a control (`Input`, `Textarea`, `Select`, `Slider`, `MultiSelect`, `RadioGroup` or `ToggleGroup`). The control may be written out, chosen by a condition, or drawn by a function the element calls: a field built by hand. A component imported under another name (`Label as L`) or read from a namespace import (`DS.Label`) counts as itself. | A `Label` beside a `Checkbox`, a `RadioGroupItem` or a `Switch`, and a `Label` whose control is not its sibling. | `FormField` |
| `control-name` | A control of the design system (`Input`, `Textarea`, `SelectTrigger`, `Checkbox`, `Switch`, `Slider`, `RadioGroup`, `MultiSelectTrigger`, `InputGroupInput`, `InputGroupTextarea`) that the file shows has no accessible name: it has no `aria-label` or `aria-labelledby`, no `Label`, `FieldLabel` or `label` is around it, and either it has no `id` or no `htmlFor` in the file matches its fixed `id`. A `FieldLabel` or a `Label` with no `htmlFor` beside it names nothing, and the message says so. `FormField` names its child when its `htmlFor` matches the child's `id`, or when the child is a function that spreads the props it is given. | A control the file cannot decide: props spread on it, an `id` computed at run time, a computed `htmlFor` anywhere in the file, a control given as a prop or as the direct child of a component outside the design system, a control inside `FormControl`, and a control that is the whole of what a function returns, which its caller labels. A control imported from outside the design system, and `type="hidden"`, are not read. | Give the control an accessible name: put it in `FormField` with `htmlFor` set to its `id` (or as a function child that spreads the props it is given), tie a `Label` to it with `htmlFor`, or give it an `aria-label`. `FormField`, `Label` |
| `inline-style` | An object written in a `style` prop that sets a color (`color`, `background`, `backgroundColor`, `backgroundImage`, `border` and its sides, any `border…Color`, `outline`, `outlineColor`, `fill`, `stroke`, `caretColor`, `accentColor`, `textDecorationColor`, `boxShadow`), or that gives a size or position (`width`, `height`, their `min` and `max` forms, `fontSize`, `padding`, `margin`, `gap`, `top`, `right`, `bottom`, `left`, `inset` and their sides, `borderWidth`, `borderRadius`, `flexBasis`) a number other than 0 or a text with a `px` length. | Keys that start with `--`. A size or position whose value is computed (a name, a call, arithmetic, a template with a substitution) or is not in pixels (`"40%"`, `"2rem"`, 0). Every key not listed, so `transform`, `translate`, `opacity`, `gridTemplateColumns` and `display` pass. A `style` prop given a name instead of an object is not read. | Use a utility class on a theme token. Pass a computed color through a CSS custom property (`style={{ "--swatch": color }}` with `bg-(--swatch)`). Use a spacing or size utility class (`w-64`, `h-9`, `gap-2`), or pass a size computed from data. |
| `color-literal` | A color written in any text of the code: `rgb(`, `rgba(`, `hsl(`, `hsla(`, `oklch(` or `oklab(`; a Tailwind palette utility (`bg-red-500`, `text-green-600/50`, `dark:border-zinc-800`) or a `white` or `black` utility (`text-white`, `bg-black/50`); a CSS named color inside a Tailwind arbitrary value (`bg-[red]`, `shadow-[0_0_0_1px_black]`), or as the whole value of a color attribute of a lower-case element (`fill="red"`, `stroke="black"`, `stopColor="white"`). A hex color (`#fff`, `#1a2b3c`) fails where the text shows it is a color: the whole text is the hex; the text is a CSS value of lengths, a few keywords and colors (`"1px solid #e5e7eb"`); the hex is inside a Tailwind arbitrary value (`bg-[#fff]`); it follows a CSS property that takes a color (`color: #fff`, `--accent: #fff`); or it is an argument of a CSS function that takes colors (`linear-gradient(#fff, #000)`). | Theme token utilities (`bg-muted`, `text-destructive`, `border-border`), `var(--…)`, and a color function whose first argument is `var(--…)`. A `#` with hex digits in other text, such as an issue number in a sentence (`"see #123"`, `"fixes #abc"`), is not a color. `transparent` and `currentColor` are not named colors. Import paths are not read. | Use a theme token: a utility such as `bg-muted`, `text-muted-foreground`, `text-destructive` or `border-border`, or a variable such as `var(--chart-1)`. `StatusLabel` |
| `clickable-without-role` | A `div` or a `span` with `onClick` and no `role`. | A `div` or `span` that states its `role`, and every other element. | `Button` |

An exception is a comment on the line, or on the line above it, that names the rule and
gives the reason in words:

```tsx
{/* design-system: allow raw-element because the browser's own file input is styled by its label */}
<input type="file" />
```

A comment with no reason fails, and so does one that matches nothing.
