## What and why

<!-- What does this change, and why? If there is an issue for it: Closes #123 -->

## How it was tested

<!-- Commands you ran. If you used a GPU: the GPU, the driver and the vLLM version. -->

## Effect on results

<!-- Does it change how energy is counted, how a run is judged or how the controller decides?
     If so, what does it mean for older results? Otherwise write "none". -->

## Checklist

- [ ] `make test` and `make lint` pass; for the dashboard, `npm run typecheck`, `npm test` and `npm run build`
- [ ] A test covers the change
- [ ] Documentation and `CHANGELOG.md` are updated, if users will notice the change
- [ ] No values that belong to one GPU, model or cluster are in the code
- [ ] Every commit is signed off (`git commit -s`)
