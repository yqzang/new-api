import assert from 'node:assert/strict'
import { after, afterEach, test } from 'node:test'

import { Window } from 'happy-dom'

import en from '@/i18n/locales/en.json'
import zh from '@/i18n/locales/zh.json'

const domWindow = new Window()
for (const key of [
  'window',
  'document',
  'navigator',
  'HTMLElement',
  'HTMLInputElement',
  'Node',
  'NodeFilter',
  'Element',
  'Event',
  'CustomEvent',
  'KeyboardEvent',
  'MutationObserver',
  'getComputedStyle',
  'requestAnimationFrame',
  'cancelAnimationFrame',
] as const) {
  Object.defineProperty(globalThis, key, {
    configurable: true,
    value: domWindow[key],
  })
}
const { act } = await import('react')
const { createRoot } = await import('react-dom/client')
const { createInstance } = await import('i18next')
const { I18nextProvider, useTranslation } = await import('react-i18next')
const { QueueFieldLabel } = await import('../field-label')
const i18n = createInstance()
await i18n.init({
  lng: 'en',
  resources: { en, zh },
})
;(
  globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT?: boolean }
).IS_REACT_ACT_ENVIRONMENT = true

const helpKey =
  'Candidate initial cap: minimum ≤ initial ≤ static cap. New enforce policies start at the safe fallback; existing protection can keep a lower cap. Use an audited temporary override to raise it; recovery may later exceed this initial value.'
let root: ReturnType<typeof createRoot> | undefined
let container: HTMLDivElement | undefined

afterEach(async () => {
  await act(async () => root?.unmount())
  container?.remove()
  root = undefined
  container = undefined
  await i18n.changeLanguage('en')
})
after(() => domWindow.close())

function HelpForm(props: { onSubmit: () => void }) {
  const { t } = useTranslation()
  return (
    <form
      onSubmit={(event) => {
        event.preventDefault()
        props.onSubmit()
      }}
    >
      <QueueFieldLabel htmlFor='initial-cap' help={t(helpKey)}>
        {t('Initial concurrency cap')}
      </QueueFieldLabel>
      <input id='initial-cap' disabled />
    </form>
  )
}

test('clicking help for a disabled setting reveals guidance without submitting the form', async () => {
  let submissions = 0
  container = document.createElement('div')
  document.body.append(container)
  root = createRoot(container)
  await act(async () => {
    root?.render(
      <I18nextProvider i18n={i18n}>
        <HelpForm onSubmit={() => submissions++} />
      </I18nextProvider>
    )
  })

  const label = container.querySelector('label')
  const button = container.querySelector('button')
  const input = container.querySelector('input')
  assert.ok(button)
  assert.ok(input)
  assert.equal(label?.htmlFor, input.id)
  assert.equal(
    button.getAttribute('aria-label'),
    'Help for Initial concurrency cap'
  )
  assert.equal(button.disabled, false)
  await act(async () => button.click())
  const tooltip = document.querySelector('[role="tooltip"]')
  assert.ok(tooltip)
  assert.ok(tooltip.textContent?.includes(en.translation[helpKey]))
  assert.equal(button.getAttribute('aria-describedby'), tooltip.id)
  assert.equal(submissions, 0)

  await act(async () => {
    await i18n.changeLanguage('zh')
  })
  assert.equal(
    button.getAttribute('aria-label'),
    i18n.t('Help for {{field}}', { field: i18n.t('Initial concurrency cap') })
  )
  assert.ok(
    document
      .querySelector('[role="tooltip"]')
      ?.textContent?.includes(zh.translation[helpKey])
  )
})

test('keyboard focus opens help and Escape dismisses it', async () => {
  container = document.createElement('div')
  document.body.append(container)
  root = createRoot(container)
  await act(async () => {
    root?.render(
      <I18nextProvider i18n={i18n}>
        <HelpForm onSubmit={() => assert.fail('help must not submit')} />
      </I18nextProvider>
    )
  })
  const button = container.querySelector('button')
  assert.ok(button)
  await act(async () => {
    document.dispatchEvent(
      new KeyboardEvent('keydown', { key: 'Tab', bubbles: true })
    )
    button.focus()
  })
  assert.equal(document.activeElement, button)
  assert.ok(document.querySelector('[role="tooltip"]'))
  await act(async () => {
    button.dispatchEvent(
      new KeyboardEvent('keydown', { key: 'Escape', bubbles: true })
    )
  })
  assert.equal(button.hasAttribute('aria-describedby'), false)
  assert.equal(document.activeElement, button)
})
