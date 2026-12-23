---
title: Summon Extension
description: Load sources and delegate tasks to subagents
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';
import { PlatformExtensionNote } from '@site/src/components/PlatformExtensionNote';
import GooseBuiltinInstaller from '@site/src/components/GooseBuiltinInstaller';

The Summon extension lets you load reusable task sources into goose's context and delegate work to [subagents](/docs/guides/context-engineering/subagents).

You can load different types of sources:
- [**Recipes**](/docs/guides/recipes) - Automated task definitions with prompts and parameters
- **Agents** - Reusable agent definitions stored in agent directories
- **Subrecipes** - Recipe-local tasks available from the current recipe

This is useful when you want goose to reuse a task definition, hand work to another agent, or run read-only research in parallel. Skills are loaded by the separate [Skills platform extension](/docs/guides/context-engineering/using-skills).

:::info
This extension is available in v1.25.0+.
:::

## Configuration

<PlatformExtensionNote/>

<Tabs groupId="interface">
  <TabItem value="ui" label="goose Desktop" default>
  <GooseBuiltinInstaller
    extensionName="Summon"
    description="Load sources and delegate tasks to subagents"
  />
  </TabItem>
  <TabItem value="cli" label="goose CLI">

  1. Run the `configure` command:
  ```sh
  goose configure
  ```

  2. Choose to `Toggle Extensions`
  ```sh
  ┌   goose-configure 
  │
  ◇  What would you like to configure?
  │  Toggle Extensions 
  │
  ◆  Enable extensions: (use "space" to toggle and "enter" to submit)
  // highlight-start    
  │  ● summon
  // highlight-end  
  └  Extension settings updated successfully
  ```
  </TabItem>
</Tabs>

## Example Usage

In this example, we'll create a reusable recipe and use Summon to delegate it to a subagent.

### Create a Recipe

```yaml title=".agents/recipes/release-notes.yaml"
title: Release Notes
description: Draft release notes from recent git changes
instructions: |
  Review the recent git history and changed files.
  Write concise release notes with:
  - user-facing changes
  - fixes
  - migration notes, if any
prompt: Draft release notes for the current branch.
```

### goose Prompt

```
Use summon to delegate the release-notes recipe for this branch.
```

### goose Output

```
─── delegate | summon ───────────────────────────────────────
name: release-notes
source: release-notes

The release-notes subagent reviewed the branch and drafted release notes:

## User-facing changes
- Added support for configuring project-specific extensions.
- Improved error messages when extension startup fails.

## Fixes
- Fixed stale extension state after disabling an extension.
```

## Common Summon Commands

Ask goose to use Summon in natural language, or call the tools directly:

```text
load()
load(source: "release-notes")
delegate(name: "notes", source: "release-notes")
delegate(
  name: "links",
  contract: {
    summary: "Clean up the docs before the release",
    deliverables: ["A list of stale links with the page each one is on"],
    constraints: ["Do not edit any files"],
    resources: ["documentation/docs"]
  },
  instructions: "Review these docs and report stale links",
  is_background: true
)
send_message(to: "links", message: "Skip the blog posts")
read_messages(agent: "links")
```

Calling `load()` with no arguments lists available sources.

### Delegating Work

Every new subagent gets a short `name` made of letters, digits, `-`, and `_`. A task without a `source` also needs a `contract`, which tells the subagent what to achieve (`summary`), what to hand back (`deliverables`), which rules to follow (`constraints`), and what helps with the work (`resources`). Subagents working on the same goal can share one contract, with their individual tasks in `instructions`.

By default, `delegate` waits for the subagent to finish and returns its result. With `is_background: true`, goose continues working right away, and the subagent's messages and result arrive while it works.

### Messages Between Agents

| Tool | Available to | What it does |
|------|--------------|--------------|
| `send_message` | goose and subagents | Sends a message to one agent by name. Subagents reach goose as `main`. Only goose can message everyone, using `all`. |
| `read_messages` | goose | Shows the messages the agents exchanged, optionally for a single agent. |

Subagents can set `wait_for_reply: true` to wait up to two minutes for an answer. Messages between two subagents are shown to you but are not added to goose's conversation; goose reads them with `read_messages` when it needs them.

Subagents can send messages even when you restrict their extensions, but they cannot delegate work themselves.
