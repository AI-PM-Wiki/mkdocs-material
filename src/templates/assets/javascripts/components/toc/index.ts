/*
 * Copyright (c) 2016-2025 Martin Donath <martin.donath@squidfunk.com>
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NON-INFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 */

import {
  Observable,
  Subject,
  asyncScheduler,
  combineLatestWith,
  debounceTime,
  defer,
  distinctUntilChanged,
  distinctUntilKeyChanged,
  endWith,
  filter,
  finalize,
  ignoreElements,
  map,
  merge,
  observeOn,
  of,
  repeat,
  scan,
  share,
  skip,
  switchMap,
  takeUntil,
  tap,
  withLatestFrom
} from "rxjs"

import { feature } from "~/_"
import {
  Viewport,
  getElement,
  getElementContainer,
  getElementSize,
  getElements,
  getLocation,
  getOptionalElement,
  watchElementSize
} from "~/browser"

import { Component, getComponentElement } from "../_"
import { Header } from "../header"
import { Main } from "../main"

/* ----------------------------------------------------------------------------
 * Types
 * ------------------------------------------------------------------------- */

/**
 * Table of contents
 */
export interface TableOfContents {
  prev: HTMLAnchorElement[][]          /* Anchors (above the viewport) */
  active: HTMLAnchorElement[][]        /* Anchors (inside the viewport) */
  next: HTMLAnchorElement[][]          /* Anchors (below the viewport) */
  current: HTMLAnchorElement[]         /* Section at the reading position */
}

/* ----------------------------------------------------------------------------
 * Helper types
 * ------------------------------------------------------------------------- */

/**
 * Watch options
 */
interface WatchOptions {
  viewport$: Observable<Viewport>      /* Viewport observable */
  header$: Observable<Header>          /* Header observable */
}

/**
 * Mount options
 */
interface MountOptions {
  viewport$: Observable<Viewport>      /* Viewport observable */
  header$: Observable<Header>          /* Header observable */
  main$: Observable<Main>              /* Main area observable */
  target$: Observable<HTMLElement>     /* Location target observable */
}

/* ----------------------------------------------------------------------------
 * Functions
 * ------------------------------------------------------------------------- */

/**
 * Watch table of contents
 *
 * This is effectively a scroll spy implementation which will account for the
 * fixed header and automatically re-calculate anchor offsets when the viewport
 * is resized. The returned observable will only emit if the table of contents
 * needs to be repainted.
 *
 * This implementation tracks an anchor element's entire path starting from its
 * level up to the top-most anchor element, e.g. `[h3, h2, h1]`. Although the
 * Material theme currently doesn't make use of this information, it enables
 * the styling of the entire hierarchy through customization.
 *
 * Note that all anchors inside the viewport are the items of the `active`
 * anchor list, so a section is highlighted as soon as its heading enters the
 * viewport and stays highlighted until it leaves it. The current anchor - the
 * section the viewport starts in - is `current`, using the original layout
 * adjustment for anchor navigation.
 *
 * @param el - Table of contents element
 * @param options - Options
 *
 * @returns Table of contents observable
 */
export function watchTableOfContents(
  el: HTMLElement, { viewport$, header$ }: WatchOptions
): Observable<TableOfContents> {
  const table = new Map<HTMLAnchorElement, HTMLElement>()

  /* Compute anchor-to-target mapping */
  const anchors = getElements<HTMLAnchorElement>(".md-nav__link", el)
  for (const anchor of anchors) {
    const id = decodeURIComponent(anchor.hash.substring(1))
    const target = getOptionalElement(`[id="${id}"]`)
    if (typeof target !== "undefined")
      table.set(anchor, target)
  }

  /* Compute necessary adjustment for header */
  const adjust$ = header$
    .pipe(
      distinctUntilKeyChanged("height"),
      map(({ height }) => {
        const main = getComponentElement("main")
        const grid = getElement(":scope > :first-child", main)
        return {
          visible: height,
          reading: height + 0.8 * (grid.offsetTop - main.offsetTop)
        }
      }),
      share()
    )

  /* Compute partition of previous, active and next anchors */
  const partition$ = watchElementSize(document.body)
    .pipe(
      distinctUntilKeyChanged("height"),

      /* Build index to map anchor paths to vertical offsets */
      switchMap(body => defer(() => {
        let path: HTMLAnchorElement[] = []
        return of([...table].reduce((index, [anchor, target]) => {
          while (path.length) {
            const last = table.get(path[path.length - 1])!
            if (last.tagName >= target.tagName) {
              path.pop()
            } else {
              break
            }
          }

          /* If the current anchor is hidden, continue with its parent */
          let offset = target.offsetTop
          while (!offset && target.parentElement) {
            target = target.parentElement
            offset = target.offsetTop
          }

          /* Fix anchor offsets in tables - see https://bit.ly/3CUFOcn */
          let parent = target.offsetParent as HTMLElement
          for (; parent; parent = parent.offsetParent as HTMLElement)
            offset += parent.offsetTop

          /* Map reversed anchor path to vertical offset */
          return index.set(
            [...path = [...path, anchor]].reverse(),
            offset
          )
        }, new Map<HTMLAnchorElement[], number>()))
      })
        .pipe(

          /* Sort index by vertical offset (see https://bit.ly/30z6QSO) */
          map(index => new Map([...index].sort(([, a], [, b]) => a - b))),
          combineLatestWith(adjust$),

          /* Re-compute partition when viewport offset changes */
          switchMap(([index, adjust]) => viewport$
            .pipe(
              scan(([prev, active, next], { offset: { y }, size }) => {
                const top = y + adjust.visible
                const bottom = y + size.height

                /* Look forward - anchors between the top and the bottom of
                   the viewport enter the active partition, anchors below it
                   stay in the next partition. Anchors above the top of the
                   viewport always pass through the active partition, so that
                   all three partitions stay sorted by vertical offset. */
                while (next.length) {
                  const [, offset] = next[0]
                  if (offset < bottom) {
                    active = [...active, next.shift()!]
                  } else {
                    break
                  }
                }

                /* Look backward */
                while (active.length) {
                  const [, offset] = active[0]
                  if (offset < top) {
                    prev = [...prev, active.shift()!]
                  } else {
                    break
                  }
                }
                while (prev.length) {
                  const [, offset] = prev[prev.length - 1]
                  if (offset >= top) {
                    active = [prev.pop()!, ...active]
                  } else {
                    break
                  }
                }
                while (active.length) {
                  const [, offset] = active[active.length - 1]
                  if (offset >= bottom) {
                    next = [active.pop()!, ...next]
                  } else {
                    break
                  }
                }

                /* Keep the original reading position for follow/tracking. */
                const last = bottom >= Math.floor(body.height)
                const reading = y + adjust.reading
                let current: HTMLAnchorElement[] = last && index.size
                  ? [...index].at(-1)![0]
                  : []
                for (const [path, offset] of [...prev, ...active]) {
                  if (offset < reading && !last)
                    current = path
                  else
                    break
                }

                return [prev, active, next, current] as [
                  [HTMLAnchorElement[], number][],
                  [HTMLAnchorElement[], number][],
                  [HTMLAnchorElement[], number][],
                  HTMLAnchorElement[]
                ]
              }, [[], [], [...index], []] as [
                [HTMLAnchorElement[], number][],
                [HTMLAnchorElement[], number][],
                [HTMLAnchorElement[], number][],
                HTMLAnchorElement[]
              ]),
              distinctUntilChanged((a, b) => (
                a[0] === b[0] &&
                a[1] === b[1] &&
                a[2] === b[2] &&
                a[3] === b[3]
              ))
            )
          )
        )
      )
    )

  /* Compute anchor paths for all partitions */
  return partition$
    .pipe(
      map(([prev, active, next, current]) => ({
        prev: prev.map(([path]) => path),
        active: active.map(([path]) => path),
        next: next.map(([path]) => path),
        current
      }))
    )
}

/* ------------------------------------------------------------------------- */

/** Width of the indicator bar */
const WIDTH = 2

/**
 * Height of the highlighted tail of the indicator bar
 */
const TAIL = 8

interface BarRow {
  anchor: HTMLAnchorElement
  x: number
  top: number
  bottom: number
}

/**
 * Compute the centre line of the visible TOC track.
 *
 * @param paths - Anchor paths in reading order
 * @param origin - Top of the list content in viewport coordinates
 * @returns Rows clipped to the expanding or collapsing chapters
 */
function getBarRows(paths: HTMLAnchorElement[][], origin: number): BarRow[] {
  const rows: BarRow[] = []
  const limits = new Map<Element, DOMRect>()
  let left = Infinity
  for (const path of paths) {
    const [anchor] = path
    const section = path.length > 1 ? path.at(-1)!.nextElementSibling : undefined
    if (section && !limits.has(section))
      limits.set(section, section.getBoundingClientRect())
    const clip = section && limits.get(section)
    if (clip && !clip.height)
      continue

    const rect = anchor.getBoundingClientRect()
    const bottom = clip ? Math.min(rect.bottom, clip.bottom) : rect.bottom
    if (bottom <= rect.top)
      continue

    left = Math.min(left, rect.left)
    rows.push({ anchor, x: rect.left, top: rect.top - origin, bottom: bottom - origin })
  }
  for (const row of rows)
    row.x += WIDTH / 2 - left
  return rows
}

/**
 * Join the rows with short curves at indentation changes.
 *
 * @param rows - Visible rows in reading order
 * @returns SVG track path
 */
function getBarPath(rows: BarRow[]): string {
  let path = ""
  for (const [index, row] of rows.entries()) {
    if (index) {
      const previous = rows[index - 1]
      const bend = Math.max(0, Math.min(4, (row.top - previous.bottom) / 2))
      path += ` C${previous.x} ${row.top - bend}` +
        ` ${row.x} ${previous.bottom + bend} ${row.x} ${row.top}`
    } else {
      path = `M${row.x} ${row.top}`
    }
    path += ` L${row.x} ${row.bottom}`
  }
  return path
}

/**
 * Mount table of contents
 *
 * @param el - Table of contents element
 * @param options - Options
 *
 * @returns Table of contents component observable
 */
export function mountTableOfContents(
  el: HTMLElement, { viewport$, header$, main$, target$ }: MountOptions
): Observable<Component<TableOfContents>> {
  return defer(() => {
    const push$ = new Subject<TableOfContents>()
    const done$ = push$.pipe(ignoreElements(), endWith(true))
    const ns = "http://www.w3.org/2000/svg"
    const holder = document.createElement("li")
    holder.className = "pm-toc-indicator"
    holder.setAttribute("aria-hidden", "true")
    const createTrack = (name: string) => {
      const svg = document.createElementNS(ns, "svg")
      svg.classList.add(name)
      const path = document.createElementNS(ns, "path")
      svg.append(path)
      holder.append(svg)
      return { svg, path }
    }
    const track = createTrack("pm-toc-track")
    const marker = createTrack("pm-toc-marker")
    el.prepend(holder)

    /* On mobile, the list itself scrolls inside the navigation drawer. */
    const scrollArea = el.closest<HTMLElement>(".md-sidebar--secondary .md-sidebar__scrollwrap") ?? el
    let currentAnchor: HTMLAnchorElement | undefined
    let paths: HTMLAnchorElement[][] = []
    const draw = (follow: boolean) => {
      const rect = el.getBoundingClientRect()
      if (!rect.width)
        return
      const origin = rect.top - el.scrollTop
      const rows = getBarRows(paths, origin)
      if (follow && !feature("toc.follow") && document.documentElement.dataset.readingToc === "current") {
        const row = rows.find(({ anchor }) => anchor === currentAnchor)
        if (row) {
          const start = scrollArea.getBoundingClientRect().top + scrollArea.clientTop
          const title = scrollArea === el ? 0 : el.previousElementSibling!.getBoundingClientRect().height
          const above = origin + row.top - start - title - TAIL
          const below = origin + row.bottom - start - scrollArea.clientHeight + TAIL
          if (above < 0 || below > 0)
            scrollArea.scrollTop += above < 0 ? above : below
        } else if (!currentAnchor) {
          scrollArea.scrollTop = 0
        }
      }
      const height = Math.max(rect.height, ...rows.map(row => row.bottom + WIDTH))
      const d = getBarPath(rows)
      holder.style.height = `${height}px`
      for (const { svg, path } of [track, marker]) {
        svg.setAttribute("viewBox", `0 0 ${rect.width} ${height}`)
        path.setAttribute("d", d)
      }

      /* Reveal the visible range of the track, preserving the reading tail. */
      const active = rows.filter(({ anchor }) =>
        anchor.classList.contains("md-nav__link--active")
      )
      let top = 0
      let bottom = 0
      if (active.length) {
        top = active[0].top
        bottom = active[active.length - 1].bottom
      } else {
        const row = rows.findLast(({ anchor }) =>
          anchor.classList.contains("md-nav__link--passed")
        )
        if (row) {
          top = Math.max(row.top, row.bottom - TAIL)
          bottom = row.bottom
        }
      }
      el.style.setProperty("--pm-toc-marker-top", `${top}px`)
      el.style.setProperty("--pm-toc-marker-height", `${bottom - top}px`)
      marker.svg.style.clipPath =
        `polygon(0 ${top}px, 100% ${top}px, 100% ${bottom}px, 0 ${bottom}px)`
    }

    const resize = new ResizeObserver(() => draw(true))
    resize.observe(el)
    if (scrollArea !== el)
      resize.observe(scrollArea)
    for (const section of getElements(":scope > .md-nav__item > .md-nav", el))
      resize.observe(section)

    push$.subscribe(state => {
      const moved = currentAnchor !== state.current[0]
      if (moved) {
        currentAnchor?.removeAttribute("aria-current")
        currentAnchor = state.current[0]
        currentAnchor?.setAttribute("aria-current", "location")
      }
      paths = [...state.prev, ...state.active, ...state.next]
      for (const [index, [anchor]] of paths.entries()) {
        const passed = index < state.prev.length
        anchor.classList.toggle("md-nav__link--passed", passed)
        anchor.classList.toggle("md-nav__link--active", !passed && index < state.prev.length + state.active.length)
      }
      draw(moved)
    })

    /* Set up following, if enabled */
    if (feature("toc.follow")) {

      /* Toggle smooth scrolling only for anchor clicks */
      const smooth$ = merge(
        viewport$.pipe(debounceTime(1), map(() => undefined)),
        viewport$.pipe(debounceTime(250), map(() => "smooth" as const))
      )

      /* Bring active anchor into view */ // @todo: refactor
      push$
        .pipe(
          filter(({ current }) => current.length > 0),
          combineLatestWith(main$.pipe(observeOn(asyncScheduler))),
          withLatestFrom(smooth$)
        )
          .subscribe(([[{ current }], behavior]) => {
            const [anchor] = current
            if (anchor.offsetHeight) {

              /* Retrieve overflowing container and scroll */
              const container = getElementContainer(anchor)
              if (typeof container !== "undefined") {
                const offset = anchor.offsetTop - container.offsetTop
                const { height } = getElementSize(container)
                container.scrollTo({
                  top: offset - height / 2,
                  behavior
                })
              }
            }
          })
    }

    /* Set up anchor tracking, if enabled */
    if (feature("navigation.tracking"))
      viewport$
        .pipe(
          takeUntil(done$),
          distinctUntilKeyChanged("offset"),
          debounceTime(250),
          skip(1),
          takeUntil(target$.pipe(skip(1))),
          repeat({ delay: 250 }),
          withLatestFrom(push$)
        )
          .subscribe(([, { current }]) => {
            const url = getLocation()

            /* Set hash fragment to active anchor */
            if (current.length) {
              const [active] = current
              const { hash } = new URL(active.href)
              if (url.hash !== hash) {
                url.hash = hash
                history.replaceState({}, "", `${url}`)
              }

            /* Reset anchor when at the top */
            } else {
              url.hash = ""
              history.replaceState({}, "", `${url}`)
            }
          })

    /* Create and return component */
    return watchTableOfContents(el, { viewport$, header$ })
      .pipe(
        tap(state => push$.next(state)),
        finalize(() => {
          resize.disconnect()
          currentAnchor?.removeAttribute("aria-current")
          push$.complete()
          holder.remove()
        }),
        map(state => ({ ref: el, ...state }))
      )
  })
}
