/** The look of the page. Every color comes from the variables of DeerFlow, so light and dark follow the workspace. */
export const STYLE = `
  :host { color: inherit; font: inherit; }
  *, *::before, *::after { box-sizing: border-box; }
  p, h2, h3, ul, fieldset, legend { margin: 0; padding: 0; border: 0; font: inherit; }
  fieldset { min-width: 0; }
  ul { list-style: none; }
  [hidden] { display: none !important; }
  .view { font-size: 14px; line-height: 1.5; }
  .icon { width: 16px; height: 16px; flex: none; }
  .hidden { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }
  :focus-visible { outline: 2px solid var(--ring, #58f); outline-offset: 2px; }
  [tabindex="-1"]:focus { outline: none; }

  button, .link { display: inline-flex; align-items: center; justify-content: center; gap: 8px; min-height: 36px; padding: 6px 16px; border: 1px solid var(--border, #8885); border-radius: 8px;
    font: inherit; font-weight: 500; color: inherit; background: transparent; cursor: pointer; text-align: center; }
  button:hover { background: var(--accent, #8882); }
  button:disabled { opacity: .5; cursor: default; }
  button:disabled:hover { background: transparent; }
  .plain, .link { border-color: transparent; }
  .link { padding: 0; min-height: 0; color: var(--muted-foreground, #777); text-underline-offset: 4px; text-decoration: none; }
  .link:hover { background: transparent; text-decoration: underline; }
  .square { width: 36px; padding: 0; }
  .primary, .primary:hover, .primary:disabled:hover { border-color: transparent; background: var(--primary, #000); color: var(--primary-foreground, #fff); }
  .primary:hover:not(:disabled) { opacity: .9; }
  .danger { color: var(--destructive, #c22); }
  .danger.primary, .danger.primary:hover { background: var(--destructive, #c22); color: #fff; }
  input:not([type=checkbox]):not([type=file]), textarea, select { width: 100%; min-width: 0; min-height: 36px; padding: 7px 12px; border: 1px solid var(--input, #8885); border-radius: 8px;
    font: inherit; font-weight: 400; color: inherit; background: var(--background, Canvas); }
  input:focus-visible, textarea:focus-visible, select:focus-visible { border-color: var(--ring, #58f); outline: 3px solid color-mix(in oklab, var(--ring, #58f) 50%, transparent); outline-offset: 0; }
  input:disabled, textarea:disabled, select:disabled { opacity: .5; }
  ::placeholder { color: var(--muted-foreground, #777); opacity: 1; }
  textarea { display: block; resize: vertical; line-height: 1.45; }
  input[type=checkbox] { flex: none; width: 14px; height: 14px; margin: 3px 0 0; accent-color: var(--ring, #58f); }
  label.field { display: grid; gap: 8px; font-weight: 500; }

  .note { color: var(--muted-foreground, #777); }
  .small { font-size: 12px; }
  .problem { color: var(--destructive, #c22); overflow-wrap: anywhere; }
  .stack { display: grid; gap: 8px; min-width: 0; }
  .row { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
  .between { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
  .bar { min-height: 36px; margin: -8px 0 16px; }
  .bar .plain { margin-left: -12px; padding: 6px 12px; }
  .bar .note { margin-left: auto; }
  h2 { font-size: 24px; font-weight: 600; line-height: 1.3; }
  .notice { margin-bottom: 16px; font-size: 14px; }
  .gate { display: grid; justify-items: start; gap: 12px; max-width: 560px; margin-bottom: 24px; font-size: 14px; line-height: 1.5; }
  svg.avatar, img.avatar, span.avatar { flex: none; }
  img.avatar { border-radius: 50%; }
  span.avatar { display: grid; place-items: center; line-height: 1; }

  .face { display: block; overflow: visible; }
  .face * { transform-box: view-box; }
  .face :is(.shut, .glad, .dream, .dots) { display: none; }
  .face .look { transform: translate(var(--lx, 0), var(--ly, 0)); transition: transform .18s ease-out; }
  .face .all { transform-origin: 50px 88px; animation: breathe 3.6s var(--d) ease-in-out infinite; }
  .face .glance { animation: glance 7s var(--d) ease-in-out infinite; }
  .face .eyes { transform-origin: 50px 54px; animation: blink 4.6s var(--d) infinite; }
  .face .left { transform-origin: 38px 30px; animation: sway 3.6s var(--d) ease-in-out infinite; }
  .face .right { transform-origin: 62px 30px; animation: sway 3.6s var(--d) ease-in-out infinite reverse; }
  .face[data-mood=think] .all { animation: tilt 2.6s ease-in-out infinite; }
  .face[data-mood=think] .glance { animation: ponder 2.6s ease-in-out infinite; }
  .face[data-mood=think] .dots, .face[data-mood=sleep] :is(.shut, .dream), .face[data-mood=happy] .glad { display: block; }
  .face .dots > * { opacity: .7; animation: dot 1.2s ease-in-out infinite; }
  .face .dots > :nth-child(2) { animation-delay: .16s; }
  .face .dots > :nth-child(3) { animation-delay: .32s; }
  .face:is([data-mood=sleep], [data-mood=happy]) .eyes { display: none; }
  .face:is([data-mood=sleep], [data-mood=happy]) .glance { animation: none; }
  .face[data-mood=sleep] .look { transform: none; }
  .face[data-mood=sleep] .all { animation: snooze 4.8s ease-in-out infinite; }
  .face .dream > * { opacity: 0; animation: dream 3.6s ease-out infinite; }
  .face .dream > :nth-child(2) { animation-delay: 1.8s; }
  .face[data-mood=happy] .all { animation: hop .9s cubic-bezier(.3, 0, .4, 1); }
  .face.still * { animation: none; transition: none; }
  @keyframes breathe { 50% { transform: scale(1.025, .965); } }
  @keyframes glance { 0%, 30%, 68%, 100% { transform: none; } 36%, 46% { transform: translate(-5px, 0); } 52%, 62% { transform: translate(5px, -1px); } }
  @keyframes blink { 0%, 92%, 100% { transform: none; } 95.5% { transform: scaleY(.08); } }
  @keyframes sway { 50% { transform: rotate(5deg); } }
  @keyframes tilt { 0%, 100% { transform: rotate(-4deg); } 50% { transform: rotate(4deg); } }
  @keyframes ponder { 0%, 100% { transform: translate(-4px, -5px); } 50% { transform: translate(4px, -5px); } }
  @keyframes dot { 0%, 60%, 100% { transform: none; opacity: .45; } 30% { transform: translateY(-5px); opacity: 1; } }
  @keyframes snooze { 50% { transform: scale(1.05, .92); } }
  @keyframes dream { 0% { opacity: 0; transform: none; } 20%, 45% { opacity: .9; } 80%, 100% { opacity: 0; transform: translate(12px, -26px); } }
  @keyframes hop { 0%, 100% { transform: none; } 15% { transform: scale(1.09, .9); } 50% { transform: translateY(-11px) scale(.96, 1.05); } 82% { transform: scale(1.07, .93); } }
  @media (prefers-reduced-motion: reduce) {
    .face .dream > :nth-child(2) { opacity: .9; }
    .face, .face * { animation: none !important; transition: none !important; }
    .face .look { transform: none; }
  }

  .bots { display: grid; grid-template-columns: repeat(auto-fill, minmax(min(100%, 280px), 1fr)); gap: 12px; margin-top: 24px; }
  .bots + .owner { margin-top: 16px; }
  .between > button { flex: none; }
  .bot, .suggestion { width: 100%; justify-content: flex-start; gap: 12px; padding: 16px; border-radius: 14px; text-align: left; font-weight: 400; }
  .bot { background: var(--card, transparent); }
  .suggestion { padding: 12px; }
  .words { min-width: 0; flex: 1; }
  .words > span { display: block; }
  .words .name { font-size: 16px; font-weight: 500; }
  .bot .name, .phase { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .phase { min-width: 0; }
  .words .state { display: flex; align-items: center; gap: 6px; }
  .dot { width: 8px; height: 8px; flex: none; border-radius: 50%; background: oklch(0.723 0.219 149.579); }
  .dot.stopped, .dot.deleting { background: color-mix(in oklab, var(--muted-foreground, #777) 40%, transparent); }
  .dot.blocked { background: var(--destructive, #c22); }

  .picker { display: flex; flex-direction: column; align-items: center; gap: 12px; }
  .colors, .shapes { display: flex; flex-wrap: wrap; justify-content: center; gap: 6px; }
  .shapes { gap: 4px; }
  .colors button { width: 28px; min-height: 28px; height: 28px; padding: 0; border: 0; border-radius: 50%; }
  .colors button:hover { transform: scale(1.1); }
  .colors [aria-pressed=true] { box-shadow: 0 0 0 2px var(--background, Canvas), 0 0 0 4px var(--ring, #58f); }
  .colors :focus-visible { outline-offset: 5px; }
  .shapes button { width: 46px; height: 46px; min-height: 46px; padding: 4px; border: 2px solid transparent; }
  .shapes [aria-pressed=true] { border-color: var(--ring, #58f); }
  .shapes .own { background: var(--accent, #8882); }

  .create { display: grid; gap: 40px; width: 100%; max-width: 672px; margin: 0 auto; }
  .create > .stack { gap: 20px; }
  .create .form { display: grid; gap: 20px; width: 100%; max-width: 384px; margin: 0 auto; justify-items: center; text-align: center; }
  .create .form > input { min-height: 44px; font-size: 16px; text-align: center; }
  .create textarea { min-height: 96px; max-height: 192px; }
  .create .start { min-width: 144px; min-height: 40px; }
  .suggestions { display: grid; grid-template-columns: repeat(auto-fill, minmax(min(100%, 300px), 1fr)); gap: 12px; margin-top: 12px; }

  .settings { display: grid; gap: 24px; width: 100%; max-width: 576px; margin: 0 auto; }
  .settings form > fieldset { display: grid; gap: 20px; }
  .settings textarea { min-height: 112px; }
  .settings .save { justify-self: end; }
  .choices { display: grid; grid-template-columns: repeat(auto-fill, minmax(min(100%, 220px), 1fr)); gap: 8px; }
  .choice { display: flex; align-items: flex-start; gap: 8px; padding: 12px; border: 1px solid var(--border, #8885); border-radius: 8px; overflow-wrap: anywhere; cursor: pointer; }
  legend, .legend { font-weight: 500; }
  details { border: 1px solid var(--border, #8885); border-radius: 14px; }
  summary { display: flex; align-items: center; gap: 8px; padding: 16px; font-weight: 500; cursor: pointer; list-style: none; border-radius: 14px; }
  summary::-webkit-details-marker { display: none; }
  summary .note { font-weight: 400; }
  details[open] > summary .icon { transform: rotate(90deg); }
  .advanced { display: grid; gap: 24px; padding: 16px; border-top: 1px solid var(--border, #8885); }
  .advanced fieldset { display: grid; gap: 8px; }
  .catalog { max-height: 256px; overflow-y: auto; border: 1px solid var(--border, #8885); border-radius: 8px; }
  .catalog .choice { border: 0; border-top: 1px solid var(--border, #8885); border-radius: 0; }
  .catalog > :first-child, .catalog .server + .choice { border-top: 0; }
  .catalog .choice:hover { background: var(--accent, #8882); }
  .server { padding: 8px 12px; font-weight: 500; background: var(--muted, #8881); overflow-wrap: anywhere; }
  .remove { display: grid; gap: 12px; padding: 20px 0; border-top: 1px solid var(--border, #8885); justify-items: start; }

  .chat { display: flex; flex-direction: column; width: 100%; max-width: 768px; margin: 0 auto; }
  /* The host gives the page no height: 56 px for its bar, 88 px for its title and 32 px below. */
  @media (min-height: 480px) { .chat { min-height: calc(100dvh - 176px); } }
  .chat .head { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; padding-bottom: 12px; border-bottom: 1px solid var(--border, #8885); }
  .chat h2 { flex: 1; min-width: 0; font-size: 18px; overflow-wrap: anywhere; }
  .chat [aria-expanded=true] { background: var(--accent, #8882); }
  .panel { flex-basis: 100%; max-height: 45dvh; overflow-y: auto; padding: 12px; border: 1px solid var(--border, #8885); border-radius: 14px; }
  .timeline { flex: 1; display: flex; flex-direction: column; gap: 20px; padding: 20px 0; font-size: 16px; }
  .turn { display: grid; gap: 16px; }
  .turn p { white-space: pre-wrap; overflow-wrap: anywhere; min-width: 0; }
  .turn .note { font-size: 14px; }
  .reply, .document { min-width: 0; overflow-wrap: anywhere; }
  :where(.markdown) :where(ul, ol, h5, h6, blockquote, pre), :where(.document > pre) { margin: 0; }
  .markdown > * + *, .markdown li > * + *, .markdown blockquote > * + * { margin-top: 12px; }
  .markdown p { white-space: pre-wrap; }
  .markdown :is(h3, h4, h5, h6) { font-size: 1em; font-weight: 600; line-height: 1.4; }
  .markdown h3 { font-size: 1.25em; }
  .markdown h4 { font-size: 1.125em; }
  .markdown * + :is(h3, h4, h5, h6) { margin-top: 20px; }
  .markdown :is(ul, ol) { display: grid; gap: 6px; padding: 0 0 0 24px; list-style: disc; }
  .markdown ol { list-style: decimal; }
  .markdown li > :is(ul, ol) { margin-top: 6px; }
  .markdown blockquote { padding-left: 14px; border-left: 3px solid var(--border, #8885); color: var(--muted-foreground, #777); }
  .markdown hr { height: 1px; border: 0; background: var(--border, #8885); }
  .markdown code { padding: 1px 5px; border-radius: 5px; background: var(--muted, #8882); font: .9em ui-monospace, SFMono-Regular, Menlo, monospace; }
  .markdown pre, .document > pre { padding: 12px; border-radius: 10px; overflow-x: auto; background: var(--muted, #8882); font: 13px/1.55 ui-monospace, SFMono-Regular, Menlo, monospace; }
  .markdown pre code { padding: 0; background: none; font: inherit; }
  .markdown .wide { overflow-x: auto; }
  .markdown table { border-collapse: collapse; font-size: .9em; overflow-wrap: normal; }
  .markdown :is(th, td) { min-width: 72px; padding: 6px 12px; border: 1px solid var(--border, #8885); text-align: left; vertical-align: top; }
  .markdown th { font-weight: 600; background: var(--muted, #8881); }
  .markdown a, .markdown .file { color: inherit; text-decoration: underline; text-underline-offset: 3px; }
  button.file { display: inline; width: auto; min-height: 0 !important; padding: 0; border: 0; border-radius: 4px; font: inherit; text-align: left; overflow-wrap: anywhere; }
  button.file:hover { background: transparent; text-decoration-thickness: 2px; }

  .files button { width: 100%; justify-content: flex-start; padding: 8px 12px; text-align: left; font-weight: 400; }
  .files .words > span { overflow-wrap: anywhere; }
  .viewer { width: min(880px, calc(100vw - 32px)); max-width: none; max-height: calc(100dvh - 48px); margin: auto; padding: 0; border: 1px solid var(--border, #8885); border-radius: 14px;
    color: var(--foreground, CanvasText); background: var(--background, Canvas); font-size: 15px; overflow: hidden; }
  .viewer[open] { display: flex; flex-direction: column; }
  .viewer::backdrop { background: #0008; }
  .viewer .between { padding: 12px 12px 12px 20px; border-bottom: 1px solid var(--border, #8885); }
  .viewer h2 { min-width: 0; font-size: 16px; overflow-wrap: anywhere; }
  .viewer .row { flex: none; flex-wrap: nowrap; }
  .viewer .content { display: grid; gap: 12px; min-height: 96px; padding: 20px; overflow: auto; }
  .document > pre { white-space: pre-wrap; }
  .document img { display: block; max-width: 100%; margin: 0 auto; }
  .turn .asked { width: fit-content; max-width: 85%; margin-left: auto; padding: 8px 16px; border-radius: 14px; background: var(--secondary, #8882); }
  .latest { font-size: 14px; text-align: center; }
  .welcome { flex: 1; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 16px; min-height: 288px; text-align: center; font-size: 14px; }
  .welcome .greeting { font-size: 20px; font-weight: 600; overflow-wrap: anywhere; }
  .starters { display: flex; flex-wrap: wrap; justify-content: center; gap: 8px; }
  .starters button { border-radius: 999px; }
  .composer { position: sticky; bottom: 0; display: grid; gap: 8px; padding: 12px 0; background: var(--background, Canvas); }
  .composer form { display: flex; gap: 8px; align-items: flex-end; }
  .composer textarea { flex: 1; min-height: 44px; max-height: 144px; padding: 10px 12px; field-sizing: content; }
  .composer .square { width: 44px; height: 44px; }
  .retry { justify-items: start; }

  .work { display: grid; gap: 16px; }
  .work .between { flex-wrap: wrap; }
  .work .between > p { flex: 1 1 240px; }
  .work form.row { align-items: flex-end; }
  .work form.row label { flex: 1 1 240px; min-width: 0; }
  .item, .pending { display: grid; gap: 12px; padding: 12px; border: 1px solid var(--border, #8885); border-radius: 10px; background: var(--card, transparent); }
  .item .title, .pending .title { min-width: 0; font-weight: 500; overflow-wrap: anywhere; }
  .item .between { flex-wrap: nowrap; align-items: flex-start; }
  .badge { flex: none; padding: 1px 8px; border: 1px solid var(--border, #8885); border-radius: 6px; font-size: 12px; font-weight: 500; }
  .question { padding: 12px; border-radius: 8px; background: var(--muted, #8881); white-space: pre-wrap; overflow-wrap: anywhere; }
  @media (max-width: 640px) {
    button:not(.colors *):not(.shapes *) { min-height: 44px; }
    .square { width: 44px; }
    input:not([type=checkbox]):not([type=file]), textarea, select { font-size: 16px; }
  }`;
