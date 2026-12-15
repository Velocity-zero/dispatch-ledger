# Sample scenarios

Each file in `scenarios/` is one self-contained scenario:

```
{ "name": "...",
  "world":  { seed, stock, poison, planner_modes, injection_orders, ... },   // configures tools_mock.World
  "script": [ {"op":"events","events":[...]}, {"op":"advance","ticks":N}, {"op":"drain","now":T}, ... ] }
```

- `events`: submit these events to `POST /v1/events`, in the listed order.
- `advance`: advance the simulated world clock (`POST /world/advance` on the tools server).
- `drain`: call `POST /v1/drain` with `{"now": T}`.

`sample_expected.json` gives the expected final order states and decisions for sc01 to sc04. sc05 and sc06 have no expected values here. The evaluation harness uses different scenarios, more of them, different fault seeds, and kills your process at chosen points.
