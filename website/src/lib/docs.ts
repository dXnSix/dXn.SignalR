import { getCollection, type CollectionEntry } from 'astro:content';
import { LIBRARY_ID } from '../../site.config.mjs';
import { libraryById, type Library } from './libraries';

export type Page = CollectionEntry<'pages'>;

export interface SidebarItem {
  text: string;
  link?: string;
  items?: SidebarItem[];
}

export interface DocSection {
  id: string;
  label: string;
  prefix: string;
  firstLink: string;
  pages: Page[];
  sidebar: SidebarItem[];
}

export const library: Library = libraryById(LIBRARY_ID);

const BASE = import.meta.env.BASE_URL.replace(/\/$/, '');

export const docRoute = (page: Page) => `${BASE}/${page.id}`;

function buildSidebar(pages: Page[]): SidebarItem[] {
  // Groups appear in the order of their first (lowest-order) page.
  const groups = new Map<string, SidebarItem[]>();
  for (const page of pages) {
    const name = page.data.group ?? 'Guides';
    if (!groups.has(name)) groups.set(name, []);
    groups.get(name)!.push({ text: page.data.title, link: docRoute(page) });
  }
  return [...groups].map(([text, items]) => ({ text, items }));
}

/** The landing page, the documentation pages in reading order, optional sections, and the sidebar. */
export async function loadDocs() {
  const all = await getCollection('pages');
  const landing = all.find((p) => p.id === 'index');
  if (!landing) throw new Error('Missing content/index.md');

  const pages = all
    .filter((p) => p.id.startsWith('docs/'))
    .sort((a, b) => (a.data.order ?? 9999) - (b.data.order ?? 9999) || a.id.localeCompare(b.id));

  const sidebar = buildSidebar(pages);

  const sections: DocSection[] = (landing.data.sections ?? []).map((sec) => {
    const prefix = sec.prefix.endsWith('/') ? sec.prefix : `${sec.prefix}/`;
    const sectionPages = pages.filter((p) => p.id.startsWith(prefix));
    return {
      id: sec.id,
      label: sec.label,
      prefix,
      firstLink: sectionPages[0] ? docRoute(sectionPages[0]) : BASE || '/',
      pages: sectionPages,
      sidebar: buildSidebar(sectionPages),
    };
  });

  return { landing, pages, sidebar, sections };
}
