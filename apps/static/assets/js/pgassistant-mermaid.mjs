import mermaid from './mermaid.esm.min.mjs';

export default mermaid;

export async function renderMermaid(querySelector) {
  const source = document.querySelector(querySelector);
  if (!source) return;
  await mermaid.run({ nodes: [source] });

  // Mermaid writes classDef colors into SVG elements as inline !important
  // declarations. Keep the original value as the fallback for light mode.
  for (const element of source.querySelectorAll('svg .node [style]')) {
    const fill = element.style.getPropertyValue('fill');
    const isLabel = element.closest('.label, .nodeLabel');
    if (fill && fill !== 'none') {
      const palette = isLabel ? '--pga-mermaid-text' : '--pga-mermaid-node-fill';
      element.style.setProperty('fill', `var(${palette}, ${fill})`, 'important');
    }

    const color = element.style.getPropertyValue('color');
    if (color && isLabel) {
      element.style.setProperty('color', `var(--pga-mermaid-text, ${color})`, 'important');
    }
  }
}
