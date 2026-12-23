/**
 * AITRA wordmark.
 * Letters take `currentColor`; the T keeps the brand orange.
 */
const A = "M86 4H118L203 169H169L101.5 33L35 169H1Z";

export function AitraLogo({ height = 18, title = "AITRA" }: { height?: number; title?: string }) {
  return <svg className="logo" viewBox="0 3 1143 167" height={height} width={height * 1143 / 167} role="img" aria-label={title}>
    <path fill="currentColor" d={A} />
    <rect fill="currentColor" x="311" y="4" width="30" height="165" />
    <path fill="#FE5421" d="M439 4H601V35H535V169H504V35H439Z" />
    <path fill="currentColor" d="M692 4H803C836 4 859 24 859 56C859 84 842 106 802 117L851 169H813L738 89V88H806C821 88 830 77 830 62C830 46 821 36 806 36H722V169H692Z" />
    <path fill="currentColor" d={A} transform="translate(939 0)" />
  </svg>;
}
