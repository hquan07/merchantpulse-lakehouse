export interface ChartLegend {
  label: string;
  color: string;
  dashed?: boolean;
}

// Export a self-contained SVG: inline SVG styles, include the HTML legend as SVG,
// and add the report title/scope so a downloaded image keeps its meaning.
export function chartSvg(
  svg: SVGSVGElement,
  title: string,
  scope: string,
  legend: ChartLegend[],
): string {
  const ns = "http://www.w3.org/2000/svg";
  const bounds = svg.getBoundingClientRect();
  if (!bounds.width || !bounds.height)
    throw new Error("Biểu đồ chưa sẵn sàng.");
  const width = Math.max(800, Math.ceil(bounds.width));
  const ratio = width / bounds.width;
  const lines = scope.match(
    new RegExp(`.{1,${Math.floor((width - 48) / 7)}}`, "gu"),
  ) || [""];
  const header = 82 + lines.length * 18;
  const height = Math.ceil(bounds.height * ratio + header + 24);
  const output = document.createElementNS(ns, "svg");
  output.setAttribute("xmlns", ns);
  output.setAttribute("width", String(width));
  output.setAttribute("height", String(height));
  output.setAttribute("viewBox", `0 0 ${width} ${height}`);
  const background = document.createElementNS(ns, "rect");
  background.setAttribute("width", "100%");
  background.setAttribute("height", "100%");
  background.setAttribute("fill", "#101a2b");
  output.append(background);
  const text = (
    value: string,
    x: number,
    y: number,
    size = 13,
    color = "#98a9c1",
  ) => {
    const element = document.createElementNS(ns, "text");
    element.textContent = value;
    for (const [key, v] of Object.entries({
      x: String(x),
      y: String(y),
      "font-size": String(size),
      fill: color,
      "font-family": "system-ui, sans-serif",
    }))
      element.setAttribute(key, v);
    output.append(element);
  };
  text(title, 24, 30, 20, "#e6edf7");
  lines.forEach((line, i) => text(line, 24, 54 + i * 18));
  let legendX = 24;
  legend.forEach((item) => {
    const line = document.createElementNS(ns, "line");
    line.setAttribute("x1", String(legendX));
    line.setAttribute("x2", String(legendX + 24));
    line.setAttribute("y1", String(header - 20));
    line.setAttribute("y2", String(header - 20));
    line.setAttribute("stroke", item.color);
    line.setAttribute("stroke-width", "3");
    if (item.dashed) line.setAttribute("stroke-dasharray", "6 4");
    output.append(line);
    text(item.label, legendX + 32, header - 16, 13, item.color);
    legendX += item.label.length * 8 + 68;
  });
  const clone = svg.cloneNode(true) as SVGSVGElement;
  const originals = [svg, ...svg.querySelectorAll("*")];
  const copies = [clone, ...clone.querySelectorAll("*")];
  const properties = [
    "fill",
    "stroke",
    "stroke-width",
    "stroke-dasharray",
    "opacity",
    "font-family",
    "font-size",
    "font-weight",
    "text-anchor",
    "letter-spacing",
    "stop-color",
    "stop-opacity",
  ];
  copies.forEach((element, i) => {
    const style = getComputedStyle(originals[i]);
    for (const property of properties)
      (element as SVGElement).style.setProperty(
        property,
        style.getPropertyValue(property),
      );
  });
  clone.setAttribute("width", String(bounds.width));
  clone.setAttribute("height", String(bounds.height));
  // Recharts uses 100% inline dimensions; pin the cloned viewport to the plot,
  // rather than letting it resize against the exported image's added header.
  clone.style.width = `${bounds.width}px`;
  clone.style.height = `${bounds.height}px`;
  clone.setAttribute("x", "0");
  clone.setAttribute("y", "0");
  const group = document.createElementNS(ns, "g");
  group.setAttribute("transform", `translate(0 ${header}) scale(${ratio})`);
  group.append(clone);
  output.append(group);
  return new XMLSerializer().serializeToString(output);
}

export function saveBlob(blob: Blob, name: string) {
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
export async function pngFromSvg(source: string): Promise<Blob> {
  const image = new Image();
  // data: images work under the dashboard CSP without allowing blob: image sources.
  image.src = "data:image/svg+xml;charset=utf-8," + encodeURIComponent(source);
  await image.decode();
  const canvas = document.createElement("canvas");
  canvas.width = image.naturalWidth * 2;
  canvas.height = image.naturalHeight * 2;
  const context = canvas.getContext("2d");
  if (!context) throw new Error("Không thể tạo ảnh PNG.");
  context.drawImage(image, 0, 0, canvas.width, canvas.height);
  return new Promise((resolve, reject) =>
    canvas.toBlob(
      (blob) =>
        blob ? resolve(blob) : reject(new Error("Không thể tạo ảnh PNG.")),
      "image/png",
    ),
  );
}
