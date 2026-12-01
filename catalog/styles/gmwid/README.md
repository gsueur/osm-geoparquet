# GMWID map styles

One MapLibre style per GMWID layer, published as each collection's
`styles/default.json` by `scripts/datasets/infra_catalog.py`.

They follow Open Infrastructure Map's drawing rules (https://openinframap.org):
lines coloured by voltage, pipelines by substance, labels with names and
ratings. Open Infrastructure Map's style is under the BSD 3-Clause licence,
reproduced in `LICENSE-openinframap.txt`. Not affiliated with Open
Infrastructure Map.

The builder sets each style's source address and fonts, and keeps a style
only if the layer's PMTiles carry every property it reads (`TILES` in
`scripts/datasets/infra.py`). Otherwise the layer gets the flat one-colour
style.
