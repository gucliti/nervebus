import React from 'react';
import {
  BaseEdge,
  Edge,
  EdgeLabelRenderer,
  EdgeProps,
  InternalNode,
  useInternalNode,
} from '@xyflow/react';

export type BidirectionalEdgeData = {
  bidirectional?: boolean;
  label?: string;
  labelColor?: string;
  labelBg?: string;
  selected?: boolean;
  onLabelClick?: () => void;
};

interface Box {
  cx: number;
  cy: number;
  w: number;
  h: number;
}

function intersectRectBorder(box: Box, dx: number, dy: number): { x: number; y: number } {
  if (dx === 0 && dy === 0) return { x: box.cx, y: box.cy };
  const scaleX = dx !== 0 ? box.w / 2 / Math.abs(dx) : Infinity;
  const scaleY = dy !== 0 ? box.h / 2 / Math.abs(dy) : Infinity;
  const t = Math.min(scaleX, scaleY);
  return { x: box.cx + dx * t, y: box.cy + dy * t };
}

function nodeBox(node: InternalNode): Box {
  const w = node.measured.width ?? 240;
  const h = node.measured.height ?? 130;
  return {
    cx: node.internals.positionAbsolute.x + w / 2,
    cy: node.internals.positionAbsolute.y + h / 2,
    w,
    h,
  };
}

function computeEndpoints(
  srcNode: InternalNode | undefined,
  tgtNode: InternalNode | undefined,
  fallback: { sx: number; sy: number; tx: number; ty: number },
  isBidi: boolean,
) {
  if (!srcNode || !tgtNode) {
    const dx = fallback.tx - fallback.sx;
    const dy = fallback.ty - fallback.sy;
    const dist = Math.hypot(dx, dy) || 1;
    return { ...fallback, nx: -dy / dist, ny: dx / dist };
  }

  const srcBox = nodeBox(srcNode);
  const tgtBox = nodeBox(tgtNode);
  const dx = tgtBox.cx - srcBox.cx;
  const dy = tgtBox.cy - srcBox.cy;
  const dist = Math.hypot(dx, dy) || 1;
  const nx = -dy / dist;
  const ny = dx / dist;

  const borderOffset = isBidi ? -14 : 0;
  const srcPt = intersectRectBorder(srcBox, dx, dy);
  const tgtPt = intersectRectBorder(tgtBox, -dx, -dy);

  return {
    sx: srcPt.x + nx * borderOffset,
    sy: srcPt.y + ny * borderOffset,
    tx: tgtPt.x + nx * borderOffset,
    ty: tgtPt.y + ny * borderOffset,
    nx,
    ny,
  };
}

const EdgeLabelButton: React.FC<{
  x: number;
  y: number;
  data: BidirectionalEdgeData;
}> = ({ x, y, data }) => (
  <EdgeLabelRenderer>
    <button
      type="button"
      onClick={(e) => {
        e.stopPropagation();
        data.onLabelClick?.();
      }}
      style={{
        position: 'absolute',
        transform: `translate(-50%, -50%) translate(${x}px,${y}px)`,
        pointerEvents: 'auto',
        background: data.labelBg ?? 'rgba(255, 255, 255, 0.94)',
        color: data.labelColor ?? '#334155',
      }}
      title="Click to filter these messages in Event Stream"
      className={`cursor-pointer rounded-md border px-1.5 py-0.5 text-[10px] font-semibold whitespace-nowrap shadow-xs transition-colors hover:border-sky-500 hover:ring-2 hover:ring-sky-500/25 ${
        data.selected ? 'border-sky-500 ring-2 ring-sky-500/30' : 'border-slate-300'
      }`}
    >
      {data.label}
    </button>
  </EdgeLabelRenderer>
);

export const BidirectionalEdge: React.FC<
  EdgeProps<Edge<BidirectionalEdgeData>>
> = ({
  id,
  source,
  target,
  sourceX,
  sourceY,
  targetX,
  targetY,
  style,
  markerEnd,
  data,
}) => {
  const srcNode = useInternalNode(source);
  const tgtNode = useInternalNode(target);
  const isBidi = Boolean(data?.bidirectional);

  const { sx, sy, tx, ty, nx, ny } = computeEndpoints(
    srcNode,
    tgtNode,
    { sx: sourceX, sy: sourceY, tx: targetX, ty: targetY },
    isBidi,
  );

  const curveOffset = isBidi ? -42 : 0;
  const midX = (sx + tx) / 2;
  const midY = (sy + ty) / 2;
  const path = isBidi
    ? `M ${sx} ${sy} Q ${midX + nx * curveOffset} ${midY + ny * curveOffset} ${tx} ${ty}`
    : `M ${sx} ${sy} L ${tx} ${ty}`;

  const labelX = isBidi ? midX + nx * (curveOffset * 0.55) : midX;
  const labelY = isBidi ? midY + ny * (curveOffset * 0.55) : midY;

  return (
    <>
      <BaseEdge id={id} path={path} markerEnd={markerEnd} style={style} />
      {data?.label && <EdgeLabelButton x={labelX} y={labelY} data={data} />}
    </>
  );
};
