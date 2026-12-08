"""Check topological access effects of cemetery work boundaries on route segments."""
from collections import defaultdict

CONFIRMED = 'field_route_clear'
GRID = 250
MODES = ('restricted', 'closed', 'corridor')


def point(value):
    from .journal import integer
    if not isinstance(value, (list, tuple)) or len(value) != 2:
        raise ValueError('point must provide [east,north] local survey metres')
    return tuple(integer(item, -5000, 5000, 'coordinate') for item in value)


def orient(a, b, c):
    return (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])


def on(a, b, p):
    return (orient(a, b, p) == 0 and min(a[0], b[0]) <= p[0] <= max(a[0], b[0])
            and min(a[1], b[1]) <= p[1] <= max(a[1], b[1]))


def intersect(a, b, c, d):
    sides = (orient(a, b, c), orient(a, b, d), orient(c, d, a), orient(c, d, b))
    if sides[0] * sides[1] < 0 and sides[2] * sides[3] < 0:
        return True
    return on(a, b, c) or on(a, b, d) or on(c, d, a) or on(c, d, b)


def sides(ring):
    return list(zip(ring, ring[1:] + ring[:1], strict=True))


def polygon(raw):
    if not isinstance(raw, list) or not 3 <= len(raw) <= 24:
        raise ValueError('plot must contain 3–24 polygon vertices')
    ring = [point(item) for item in raw]
    if ring[0] == ring[-1]:
        ring.pop()
    if len(set(ring)) != len(ring) or len(ring) < 3:
        raise ValueError('duplicate_or_insufficient_polygon_vertices')
    edges = sides(ring)
    area2 = sum(a[0] * b[1] - a[1] * b[0] for a, b in edges)
    if not area2:
        raise ValueError('polygon_has_no_area')
    for offset, (a, b) in enumerate(edges):
        for i in range(offset + 2, len(edges)):
            if offset == 0 and i == len(edges) - 1:
                continue
            if intersect(a, b, *edges[i]):
                raise ValueError('plot_boundary_self_intersects')
    return ring if area2 > 0 else ring[::-1]


def clean(row):
    from .journal import identifier, text
    mode = row.get('mode')
    if mode not in MODES:
        raise ValueError('unknown access mode for survey polygon')
    bounds = polygon(row.get('polygon'))
    parcel = identifier(row.get('plot'), 'plot')
    parent = row.get('corrects')
    if parent is not None:
        identifier(parent, 'corrects')
        if parent == row.get('id'):
            raise ValueError('a survey cannot correct itself')
    if mode == 'corridor' and parent is None:
        raise ValueError('an exclusion corridor must name a restricted record')
    return {'polygon': bounds, 'mode': mode, 'plot': parcel, 'corrects': parent,
            'order': text(row.get('order'), 'work order')}


def cells(points):
    bounds = [(min(axis) // GRID, max(axis) // GRID) for axis in zip(*points, strict=True)]
    return [f'{x}:{y}' for x in range(bounds[0][0], bounds[0][1] + 1)
            for y in range(bounds[1][0], bounds[1][1] + 1)]


def keys(row):
    return {f'{row["plot"]}/{cell}' for cell in cells(row['polygon'])} | {f'{row["plot"]}/topology'}


def query(data):
    from .journal import identifier
    raw = data.get('route')
    if not isinstance(raw, list) or not 2 <= len(raw) <= 20:
        raise ValueError('route must provide 2–20 waypoints')
    route = [point(item) for item in raw]
    if any(a == b for a, b in zip(route, route[1:])):
        raise ValueError('consecutive route waypoints must differ')
    return {'plot': identifier(data.get('plot'), 'plot'), 'route': route}


def terms(value):
    return [f'{value["plot"]}/topology']


def contains(ring, marker):
    inside = False
    for a, b in sides(ring):
        if on(a, b, marker):
            return 0
        if (a[1] > marker[1]) != (b[1] > marker[1]):
            if (orient(a, b, marker) > 0) == (b[1] > a[1]):
                inside = not inside
    return 1 if inside else -1


def segment_affects(ring, trail):
    a, b = trail
    return contains(ring, a) >= 0 or contains(ring, b) >= 0 or any(intersect(a, b, c, d) for c, d in sides(ring))


def inside_entirely(ring, trail):
    a, b = trail
    return contains(ring, a) == contains(ring, b) == 1 and not any(intersect(a, b, c, d) for c, d in sides(ring))


def evaluate(hits, value):
    corridors = defaultdict(list)
    survey = {}
    successors = defaultdict(list)
    for hit, warnings in hits:
        row = hit.content
        survey[hit.id] = (hit, warnings)
        if row['mode'] == 'corridor':
            corridors[row['corrects']].append((hit, warnings))
        elif row['corrects']:
            successors[row['corrects']].append(hit.id)
    missing = sorted(key for key in successors.keys() | corridors.keys() if key not in survey)
    forks = sorted(key for key, nodes in successors.items() if len(nodes) > 1)
    cycles = []
    for start in sorted(successors):
        current, visited = start, {start}
        while len(successors.get(current, ())) == 1:
            current = successors[current][0]
            if current in visited:
                cycles.append(start)
                break
            visited.add(current)
    trails = list(zip(value['route'], value['route'][1:]))
    obstructed = []
    for identifier, (hit, alerts) in survey.items():
        row = hit.content
        if row['mode'] == 'corridor' or identifier in successors:
            continue
        ring = row['polygon']
        segments, exempt = [], []
        for index, segment in enumerate(trails, 1):
            if not segment_affects(ring, segment):
                continue
            windows = corridors.get(identifier, [])
            if row['mode'] == 'restricted' and any(not warnings and inside_entirely(window.content['polygon'], segment)
                                                    for window, warnings in windows):
                exempt.append(index)
            else:
                segments.append(index)
        if segments or exempt:
            obstructed.append(dict(hit.evidence(), affected_segments=segments, corridor_segments=exempt, warnings=alerts))
    if missing or forks or cycles:
        outcome = 'topology_review_required'
    elif any(row['affected_segments'] for row in obstructed):
        outcome = 'route_intersects_work_bounds'
    elif not survey:
        outcome = 'plot_unpublished'
    elif any(row['warnings'] for row in obstructed):
        outcome = 'survey_review_required'
    else:
        outcome = CONFIRMED
    return {'outcome': outcome, 'matches': obstructed, 'match_ids': [row['id'] for row in obstructed],
            'plot': value['plot'], 'topology': {'missing_predecessors': missing, 'forked': forks, 'cycles': cycles}}
