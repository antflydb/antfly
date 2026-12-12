# Antfly consoles: how a page is built and presented

Antfly has two consoles. **Antfarm** ships with Antfly and is the console for an Antfly
instance wherever it runs. The **Cloud dashboard** is the console for Antfly Cloud, the
hosted service. This document is the grammar both follow, so that moving between them
feels like moving between pages of one product.

Antfly's claim is that many parts become one easy thing. The consoles have to look like
that claim: few nouns, few kinds of page, one way to do each thing. Calm is the test: one
action per moment, and nothing on the page raises its voice.

A page that needs something this document does not allow is a reason to change this
document first, not to make an exception on the page.

The grammar applies to every Antfly app surface. It is implemented as page templates, one
for each page type, in `@antfly/design-system/console`:

| Page type | Template |
|-----------|----------|
| List | `ListPage` |
| Detail | `DetailPage` |
| Create | `CreatePage` |
| Settings | `SettingsPage` |
| Catalog | `CatalogPage`, or `Catalog` under a `ListPage` |
| Entry | `EntryPage` |
| Workbench | `WorkbenchPage` |

A template owns its layout and accepts only its own sections, and it throws when a page
breaks a rule it can check. The rules a template cannot check are still rules.

Inside its template, a page is built from the design system's components: the
design-system check fails a raw control, a field built by hand or a color written in
place of a theme token, and [`PRIMITIVES.md`](PRIMITIVES.md) is the table of which
component each need takes.

## Nouns

Every screen is about exactly one noun. The exceptions are an entry page and a workbench,
which are about one thing a person does. A noun has one name, used in every console, the
CLI and the docs. The same word never means two things: if both consoles need a word,
they mean the same object by it.

Things that are not nouns do not get their own list or their own place in the
navigation. They are part of the noun they belong to.

Some nouns belong to a parent and have no sidebar item: an index belongs to a table, a
restore to a backup. These are child nouns. They are listed on the parent's detail page
and still get their own detail and create pages.

## Page types

There are seven. A page is one of them, built from the page template for that type, and
does not compose its own layout.

### List

One noun, as a table.

- Header: the plural noun as the title, or its collective name (Team), and one solid
  button, which creates that noun. Other list-level actions (export, import) come after
  it: one is a plain button with its own name, and several sit in a menu behind a
  three-dot button.
- One row per object. The whole row opens the object's detail page. The first column is
  its name; status comes second.
- Rows that have nothing more to show (requests, events, log lines) are records. They
  are not links.
- No forms, switches, or settings on a list. No expanding rows.
- Row actions are limited to an overflow menu, and only for actions that also exist on
  the detail page. The one exception is a list of things added to a parent (the members
  of a group): each row may carry the action that undoes the adding. When the things added
  have no page of their own (the permissions of a user), their rows are records and the
  action is a plain button at the end of the row.
- Filters sit above the table. Filters and pagination appear only when the list is long
  enough to need them.
- A list that loads whole and can grow long is a data table: its columns sort when their
  header is clicked, where order means something (name, status, dates). The order is kept
  in the address, so a view can be shared.
- Empty: one sentence that says what the noun is for, and the create button.

### Detail

One object. Every detail page has the same anatomy, in this order:

1. **Header.** Name, status, one line of identity (ID or slug, copyable), and actions on
   the right: at most one primary, the rest in a menu behind a three-dot button, last. A
   single leftover action is a plain button and not a menu. An object that belongs to an
   outside product (a connection) shows that product's logo before its name. When the
   name is the identifier (a secret's key), the copy control sits beside the name and the
   identity line does not repeat it.
2. **Alert.** Something about this object the person has to know before its facts (a
   migration running, a feature off). Omitted when there is nothing to say.
3. **Facts.** Label and value rows. Read-only.
4. **Charts**, for a page that measures something over time (see below).
5. **Related.** Lists of the things this object owns or uses, each a short table of ten
   rows at most. When there are more, an "All {nouns}" link opens the full list: the
   noun's own list page, or for a child noun a list page under this object's route.
6. **Logs.** A long read-only text that belongs to the object (an error log, the object
   as the API holds it), in the mono face with a copy control.
7. **Activity.** What happened to this object, newest first, with the same ten-row limit.
8. **Danger.** Irreversible actions, last. An object that has a Settings page carries its
   danger section there, and its detail page has none.

A page that measures something over time shows charts after its facts, in titled groups,
under one time range in the header. A chart states its unit and can show its values as a
table, so nothing is readable only by sight.

A page that reads itself again on a timer (cluster health) says how often in the header: a
labelled select beside its refresh action, with the intervals it offers and "Off", kept in
the address.

Sections that have nothing to show are omitted, not shown empty. The exception is a list
the page exists to fill (a group's members): when empty it says so in one sentence.

A detail page never holds another noun's settings, or more than ten rows of another
noun's list.

Some things exist exactly once in their scope: metrics, cluster health. Each is a detail
page titled with the concept, with no list page above it.

### Create

Making a new object that has something to fill in is a full page with its own URL.

- One column. Steps are numbered sections on that one page, in the order they are filled
  in. Later steps are visible but inactive until earlier ones are done.
- Cancel returns to the list. Success lands on the new object's detail page.
- The button that creates can always be pressed, except while its request is out. Pressed
  with something missing or wrong, it creates nothing: each field says what is wrong with
  it, focus moves to the first of them, and the page announces how many need a change.
- If the flow leaves for another site (signing in to a provider, installing an app
  there), it returns to the same page at the step it left.
- Cost is stated on the page before the button that incurs it.
- Adding existing things to a parent (members to a group) is a create page with a
  checklist, so several can be added at once.
- An operation that takes minutes (an upload, an export, a restore) keeps its ID in the
  URL, so leaving and returning resumes it. Its progress and result are one section after
  the button, the last on the page. An operation that must finish before the object can
  be created (uploading the file it is made from) is shown inside the step it belongs to.
- A step may hold a repeating group: each item is a row of inputs, with "Add {noun}"
  after the last row and "Remove {noun}" on each. The group is created with the rest of
  the form, by the page's create button. A group with a fewest or a most number of items
  says so where "Remove" or "Add" is disabled.
- A form that has an API representation may carry one switch, "Edit as JSON", which shows
  the same values in a code editor. Switching back with JSON the form cannot show is
  refused in place, with the reason.
- A noun with nothing to fill in (a backup) has no create page. The list's create button
  opens a confirmation that states what creating costs, and the new object appears in the
  list. This is the one confirmation of an action that is not destructive, and it is used
  only for a noun that costs money or time to make.

### Settings

Changing how an existing object behaves.

- A single column of titled sections. Each section is one form with its own Save button,
  enabled only when something changed. The button reads "Save", or "Save" and what the
  section holds ("Save schema"). A section holds its form and no
  links to other pages, except the step on another site described below.
- A section may carry one other action after Save, as a plain button, that takes back what
  the section's form sets ("Clear target"). It acts on this page.
- A section may hold a repeating group, as a create step may. The group is saved with
  the rest of the form, by the section's one Save button.
- A section may carry the "Edit as JSON" switch, as a create page may.
- A section may carry one action that fills its form from what the object already holds
  ("Detect from data"), as a plain button among its fields with its own pending state.
  It changes the form and saves nothing. What it did is said in one sentence under it,
  and when it fails, an alert with a retry says why.
- A section may carry one preview, after its fields and before Save, that shows what
  saving would do to a few existing objects. The preview changes nothing. A preview that
  is costly to work out is run by a plain button, and may take what it is run on in
  fields of its own.
- A section that cannot be changed right now says why, in place, and shows its current
  values. When the step that would make it changeable is taken on another site (finishing
  a step at a provider), the section offers that step as a plain button under the values,
  one for each place it can be taken. The button leaves the console and returns to this
  section. A page on another site that only tells or shows something (a provider's usage
  page) is a link, never a button, and opens in a new tab. A property that can never be changed has no section; it is a fact on the detail
  page.
- Settings live on the object's Settings page and nowhere else. Every noun with
  changeable properties has one, at `{detail}/settings`, reached by a "Settings" button
  in the detail header. An object that cannot be changed here (a secret set in the
  environment) has no "Settings" button, and its settings address says so in one sentence,
  with the way back to the object.
- The danger section is the last section.

### Catalog

The kinds of a noun that can be added, to browse and choose from. A noun has a catalog
when adding one starts by choosing among outside products a person knows by name and logo
(providers, integrations).

- Entries are tiles in a grid, grouped under category headings. This is the only grid of
  tiles in a console.
- A tile shows the product's logo, its name, one line saying what adding it gives you, and
  how many you already have ("2 connected"). The whole tile is one link, which starts
  adding that kind. A tile holds no buttons, menus or forms.
- An entry that cannot be added right now stays in place and says why on the tile. It can
  still be reached with the keyboard, so its reason is read with its name.
- Every entry is a real thing that can be added. Categories are as long as they are: no
  entry is invented, merged or stretched to fill a row.
- Search and category filters appear only when the catalog is long enough to need them.
- A catalog stands in one of two places:
  - **Under the noun's list, on one page**, when a scope holds few of the noun and what
    can be added matters as much as what exists. The title is the plural noun. The
    objects come first, as list rows under "Your {nouns}", and that section is omitted
    when there are none. The catalog follows. The header has no create button, because
    each tile creates.
  - **As the start of the create flow**, at `{list}/new`, when the list is long enough to
    need its own page. Choosing an entry opens the create page for that kind.
- Choosing an entry leads to a create page whose first step is already answered, so that
  page does not ask for the kind again.

### Entry

A page a person passes through on the way in: before they are inside a scope, while
answering an invitation, or when they are asked to sign in another way.

- An entry page states one thing: a title naming where the person is or what they are
  about to do ("Join Acme as a developer"), and one sentence saying what that means for
  them. A change of state changes the title and the sentence, and is announced.
- It has one solid button, the way on. At most one other action sits beside it, as an
  outline button. When the same action is offered for several things (one sign-in button
  for each provider), those buttons take the place of the solid button, as outline
  buttons of equal weight; offered for one thing, the button is solid.
- It can list the few things waiting for the person, such as invitations, as stacked rows
  with one link each. It shows the first twenty and says how many more there are. It has
  no filters or pages: an entry page is not a list.
- It holds no form, with one exception: when the way on needs something from the person
  (signing in with a username and a password), it holds one short form, and the form's
  submit is the page's one solid button. A submit that is refused is said in an alert above
  the form, and the form stays as it was filled in. Anything else to fill in is a create
  page.
- A problem the person must fix first is an alert above the actions, with the action that
  fixes it.
- An entry page shown before the person is inside a scope stands outside the sidebar, in
  a plain shell with the product name, the signed-in account and "Sign out". One shown in
  place of a scope's pages keeps the sidebar, so the person can switch to another scope.
- An entry page has a way on. When there is nowhere to go, the way on is "Sign out", as
  the page's button or in the shell around it. The one page without a way on is a state
  that is already taking the person on ("Opening Acme.").

### Workbench

Asking something and reading the answer: a person fills in a request, runs it, and
inspects the result (a search, a question, a statement, a model tried on an input). A
workbench is run many times and creates nothing. A workbench used for experimenting,
which some products call a playground, is this page type with different choices.

Every workbench has the same frame, so a person who has used one knows where everything
is on the next. Each workbench then declares a few choices, each from a fixed list. What
its result looks like and which controls its request uses are its own.

**The frame** is the same on every workbench.

- Header: the name of what the page does as the title ("Search", "SQL"). It holds no
  solid button. A page that offers samples has "Load sample" here, and a page that can be
  put back to its start has "Reset request" here, named for what it resets. Both are plain
  buttons and keep these names. They stand nowhere else, except that the samples may also
  be offered in the result before the first run. With several samples, "Load
  sample" opens a menu of them, each with its name and one line saying what it holds.
  Other actions are plain buttons, or sit in a menu behind a three-dot button, last, when
  there are several.
- Two regions: the request, which is what the person tries, and the result, which is what
  comes back. At desktop width they sit side by side, the request first, so both are in
  view together, unless the workbench declares another layout.
- The request is one form. It may carry the "Edit as JSON" switch, as a create page may.
- The request may hold one secondary action, a plain button with its own pending state,
  that proposes a change to the request ("Write filters"). The proposal is shown in the
  request, and the person accepts it with a plain button ("Use filters").
- The run button is the page's one solid button, and it names the action and the noun
  ("Run search", "Run statement"), never one word. It sits at the end of the request,
  because it acts on what was just filled in. While the request runs it becomes "Cancel
  request".
- Cmd+Enter, or Ctrl+Enter, runs the request from anywhere on the page, when the run
  button could be pressed. A link or a button with the focus keeps the key, and so does
  anything inside an open dialog, menu or list of options, or inside another form. A
  workbench with no run button leaves the key alone.
- A double click on the run button starts one run and does not cancel it.
- The result bar is the top of the result, and it has one order. First the facts of what
  ran, each a short label and a value: how many came back, which model, the time taken.
  Then the view control. Then the actions on the result: "Copy {noun}" first, and the
  page's own (an export) after it. A fact that is a status is drawn as every status is,
  with its dot and one word. No other fact is colored.
- The last view of every view control is "Raw": the request as it is sent and, after a
  run, the response as it arrived. It can be chosen before the first run whenever the
  form holds a request, so a request can be read before it is sent.
- Before the first run, the result says in one sentence what running shows. It may offer
  the samples there too.
- While the request runs, the previous result stays on screen, marked as the result of
  the previous run. A skeleton in the shape of the result is shown only when there is no
  previous result. A result that arrives in parts is shown as it arrives.
- A request that returns nothing says so in one sentence, in place of the result.
- A failed request shows an alert with a retry. The previous result stays under the
  alert, marked the same way. A refused or failed request always shows the server's own
  message as data under the alert's sentence. The request stays as it was filled in after
  a failure or a cancellation.
- When it is not known whether a failed request was applied (a statement whose answer
  did not arrive), the alert has no retry. The workbench holds new requests, with the
  reason at the run button, until the person has checked the outcome and says so with a
  plain button in the header.
- When something the workbench needs is missing or turned off (no model, no index of the
  kind being queried), the page says so in one notice, with the action that fixes it.
  When the request can still be filled in and partly used, the notice stands above a
  working request. Only when nothing on the page can work does the notice take the place
  of the request and the result.
- The address holds the choices of the experiment, so a link can be shared: the
  operation, the model, the connection, the index, the sample by its name, structured
  settings, a short query or question, and the chosen view. It never holds a text the
  person wrote or pasted, or any part of one: a JSON body, a document or a passage, an
  uploaded file, a free-form prompt, or any field that can hold a credential. An older
  address that holds one opens the page as if it did not, and loses it.
- Arriving at a workbench from a link, a reload or the history runs the request in its
  address only when that request reads nothing but the server's own tables and indexes:
  a search, a time series, a graph query or a look-up, where any embedding is done by
  the index's own embedder. A request that sends what a person entered to a model, a
  generator or an inference connection, or whose address can choose the model or
  connection that receives it, is filled in and waits for the person: the run button,
  or a change in this visit on a workbench that runs without it. A request that writes
  or changes data never runs from the address. `WorkbenchPage` holds to this for its
  automatic runs: they wait for a change by the person unless the page declares
  `run.onlyReadsServer`.
- A workbench may keep input in the browser between visits. That is a draft. It has no
  name, no list and no address. A draft belongs to one person on one server, and is kept
  in the browser's storage only when the console knows who that person is. When it does
  not, as when the page that loads the console signs people in and does not say who, the
  draft lasts as long as the page, and nothing is read from or written to the browser's
  storage. The same holds for anything else a console keeps in the browser for a person.
  A draft is filled back in only where it was entered: for the same connection and the
  same model. A link that names another one opens the page without it.
- A field that can hold a credential, such as a raw request body that may carry a
  provider's API key, is never kept in the browser's storage. It is kept in memory for
  as long as the page is open, so it stays while the person moves between the
  workbench's operations and views, and is gone when the page is loaded again.
- A workbench creates no nouns. Anything a person keeps is a noun with its own pages. A
  workbench may link to the thing it runs against, and may show it beside the request
  (the items of an eval set) with the action that edits it, which opens that noun's own
  page.

**The choices.** A workbench declares one option for each, from this list and no other.

| Choice | Options |
|--------|---------|
| How it runs | On the button. When a field changes. As the person types, after a short pause. The last two start once the person has changed something in this visit, or at once for a request that only reads the server's own tables and indexes. A workbench that runs without the button has no run button: a status line in its place says how the page runs, and says what is still needed. |
| Steps | One run. Two named steps, where the second needs the first's result ("Search documents", then "Rerank results"). One run with at most two plain buttons beside the run button that run the same request another way ("Explain statement", "Profile statement"). In each, the button that accepts a proposal may also run ("Use filters and run"). |
| Layout | Request beside result. Stacked, for a request that needs the full width (a statement editor): the request, then the result. Conversation, for an exchange with a model: the turns first, each appended to the result, and the request under them. Enter sends, Shift+Enter starts a new line, the turns scroll in a region of their own that follows the newest one until the person scrolls back, and "Clear conversation" empties the result. |
| First view | A table or text. A drawing made for the purpose, when the drawing is what the tool is for. A table or text view is among the views either way. |
| Views | Views draw the same result differently (Table, Graph). One view may hold a drawing together with its list or its inspector. A selector for which part of a result in several parts is shown ("Image 1", "Image 2") is a second control, under the result bar. |
| Comparing | None. Before and after inside one result. "Keep for comparison", which holds one earlier run beside the next, each under one line that sums up its request, until "Stop comparing". |
| Controls | Anything a person changes while experimenting is always visible. The closed "Options" group holds only what is set once. A control that needs no request may filter the result that is shown, without a run. It sits under the result bar. |
| Actions on a result | An action that adds to the result in place ("Expand neighbors") shows its own pending state. It never blanks the result or resets its pan and zoom. |

**The canvas**, inside the frame, is the workbench's own: what a drawn result looks like
(highlighted spans, score bars, boxes over an image, sparklines, a drawn graph) and which
controls the request uses (sliders, chips, a microphone button, a drop zone). The rules
of this document still apply there:

- A result that is drawn follows the rule for charts: it states its unit and can show its
  values as a table. A result may frame a working component from another package with a
  border.
- A control that acts is a button with its name ("Record audio"). Icon-only buttons are
  used only where the shared vocabulary allows them.
- The view control and the selector for the part shown are the one exception to the rule
  against tabs. The chosen view and the chosen part are kept in the address.
- There is no grid of tiles. Several results are rows, a table or a drawing.

## Verbs

Each verb has one surface.

| Verb | Surface |
|------|---------|
| Look at many | List page |
| Look at one | Detail page |
| Choose what kind to add | Catalog |
| Create | Create page |
| Change | The object's Settings |
| Ask something and read the answer (search, query, try a model) | Workbench |
| A single action on an object (run, rotate, restore, pause) | A button in the detail header |
| Confirm | Dialog |
| Report the result of an action | Toast, and the page updates |

Dialogs are only for confirmation, and only when the action destroys data, cannot be
undone, cuts off access, interrupts service, or costs money. Revoke, rotate, delete,
disconnect, disable, restore and restart always confirm. The dialog states the consequence
and names the object. Deleting an object that holds data (a table, a backup) requires
typing its name; removing a credential or a connection does not. A confirmation may also
ask for proof of identity (a password, or a recent multi-factor sign-in) when the action
changes who controls the account. A confirmation also opens before creating a noun with
nothing to fill in, when making it costs money or time (see Create). The one other use of
a dialog is showing a secret
exactly once, after it is created or rotated; that dialog closes only with "Done".

Each verb is defined by what happens, and a noun takes the verb that matches what its
action does. If a noun's action changes, its verb changes with it.

| Verb | Means |
|------|-------|
| Check connection | Test that stored credentials still work |
| Run now | Start a job's run now, outside its schedule |
| Revoke | A credential (a key, token, client or invitation link) stops working immediately |
| Disconnect | An account signed in at a provider is removed from here; nothing changes at the provider |
| Archive | It stops and is hidden by default, with its history kept |
| Delete | Anything else is removed for good |

There are no slide-out panels, no forms inside tables, and no inline editing on detail
pages. A dialog holds no form; the one field a confirmation may hold is the typed name or
the proof of identity above.

## Layout

- One content column with a fixed maximum width. Nothing sits beside it. The column
  starts at the left edge of the content area on every page, so a title stands in the
  same place from one page to the next. The one exception to the width is a workbench: it
  may use the full width of the content area, and where that area is at least 960 pixels
  wide its request and its result sit side by side. Below that width they stack, the
  request first. A conversation keeps its turns and its request to a width that reads
  well, from the same left edge, and its header and its result bar span the page as on
  every workbench. A statement or a code block in a workbench may be taller than
  elsewhere.
- Flat. A border earns its place only around a form field, a code block, a chart, the
  danger section, or a drawing or a working component in a workbench result. No card
  inside a card, and no grids of tiles outside a catalog.
- At most one primary (solid) button per page. Everything else is outline or text. Where
  it sits depends on the page type:
  - List: top right in the header, the create button. On an empty list it moves into the
    body, after the sentence.
  - Detail: top right in the header.
  - Create: after the last step, the button that creates.
  - Entry: in the body, after the sentence and anything listed.
  - Workbench: the run button, at the end of the request. A workbench that runs without
    the button has none.
  - Settings and Catalog have none: Save is an outline button, and each tile creates.
- There are no tabs. A page shows one thing, and moving to another thing is navigation.
  The one exception is a workbench result: its view control, and its selector for the
  part shown.

## Navigation

The sidebar is the only navigation. It is scoped: the top of the sidebar names the object
you are inside, and is where you switch to another or step back out. Every sidebar item
is a List, a Detail, a Settings page or a Workbench for that object. Pages below those
(one object from a list, a create page) keep their parent highlighted, and the breadcrumb
carries the rest of the path, naming objects by name and never by ID. At phone width the
breadcrumb shows the current page alone.

## Shared vocabulary

- **Status** is a colored dot and one word, from one list per noun. The same state has
  the same word and color everywhere.
- **Dates** are "Jan 9, 2024" or "Jan 9, 2024, 4:00 PM". Relative time is used only for
  "last used" and "last run". A record of something a program did (a request, a log line)
  shows seconds: "Jan 9, 2024, 4:00:07 PM".
- **Values are humanized.** No raw enum values, Kubernetes units, wildcards, or cron
  strings. IDs, URLs, table names and versions are data and use the mono face with a copy
  control.
- **Sentence case** for every heading, label and button.
- **Buttons name the action and the noun** ("Create key", "Delete table"). Icon-only
  buttons are not used for actions, with three exceptions: the three-dot button that opens
  a menu, the copy control beside a value, and the controls of the shell around every
  page (the sidebar toggle, the theme toggle, the command palette button and a banner's
  dismiss button). Each of them carries a name that says what it does. The buttons this
  document names in one word ("Cancel", "Retry", "Done", "Settings") keep that word.
- **Loading** is a skeleton in the shape of the content. **Errors** are an alert with a
  retry, in place of the content that failed. A workbench keeps its previous result on
  screen through both, and leaves the retry out when asking again could apply a request
  twice.
- **When the noun a page shows is turned off on the instance**, the page shows one notice
  in place of its content, saying what is off.
- **Limits are stated at the control**, before the person hits them.
- **A secret or a password is hidden as it is typed.** A labelled checkbox under the field
  shows it ("Show value", "Show password").
- **Permission is stated at the control.** A control the person may not use is shown
  disabled, with one line saying who can use it. A page they may not read shows one
  notice in place of its content. Navigation items are never hidden by role. When the
  person's role cannot be checked, a page they could read either way stays, with its
  controls disabled and an alert offering a retry; a page only some roles may read shows
  the error in place of its content.
- **Copy** follows the instruction register: literal, complete sentences, one name per
  thing, no internal names.
