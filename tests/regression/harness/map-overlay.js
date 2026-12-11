// Map overlays.  Parts:
//   setup  the survey, its records and the overlay, each made once and kept; refused and CSV uploads
//   check  the overlay is listed for the survey, and a map with no question grouped by it by location and by name
const square = ([x, y]) => ({ type: 'Polygon', coordinates: [[[x, y], [x + 1, y], [x + 1, y + 1], [x, y + 1], [x, y]]] });
const geojson = names => JSON.stringify({ type: 'FeatureCollection', features: Object.entries(names)
	.map(([n, c]) => ({ type: 'Feature', properties: { name: n, code: n.slice(0, 1) }, geometry: square(c) })) });
const listOverlays = async () => getJson('/surveyKPI/shared/overlays');
async function upload(name, file, fileName, extra) {
	const fd = new FormData();
	fd.append('id', '0');
	fd.append('name', name);
	fd.append('description', 'regression test');
	Object.entries(extra || {}).forEach(([k, v]) => fd.append(k, v));
	fd.append('file', new Blob([file]), fileName);
	const r = await fetch('/surveyKPI/shared/overlays', { method: 'POST', headers: H, body: fd });
	return { status: r.status, text: await r.text() };
}
const recId = r => 'uuid:mo-kept-' + r.id;

if (CONFIG.part === 'setup') {
	const a = await ensureSurvey(T.survey);
	if (a) {
		for (const r of T.records) {
			if (!(await record(a.ident, recId(r)))) {
				check('record ' + r.id + ' made', await submit(a.ident, recId(r), { mo_loc: r.lat + ' ' + r.lon + ' 0 5', mo_area: r.area }));
			}
		}
		let o = (await listOverlays()).find(x => x.name === T.overlay.name);
		if (!o) {
			const u = await upload(T.overlay.name, geojson(T.overlay.squares), 'squares.geojson', { keyProperty: T.overlay.key, labelProperty: T.overlay.key });
			check('overlay uploaded', u.status === 200, u.status + ' ' + u.text.slice(0, 120));
			o = (await listOverlays()).find(x => x.name === T.overlay.name);
		}
		check('overlay kept', o && o.features === 3 && o.keyProperty === T.overlay.key, o ? o.features + ' ' + o.keyProperty : 'missing');
		check('properties listed', o && (o.properties || []).includes('code'), o ? (o.properties || []).join(',') : '');
		const dup = await upload(T.overlay.name, geojson(T.overlay.squares), 'squares.geojson');
		check('duplicate name refused', dup.status === 409, String(dup.status));
		const pts = await upload('Regression points ' + CONFIG.run, JSON.stringify({ type: 'FeatureCollection', features: [{ type: 'Feature', properties: { name: 'p' }, geometry: { type: 'Point', coordinates: [150, -30] } }] }), 'points.geojson');
		check('no polygons refused', pts.status === 400, pts.status + ' ' + pts.text.slice(0, 80));
		check('nothing kept from a refused file', !(await listOverlays()).some(x => x.name.indexOf('Regression points') === 0));
		const csvName = 'Regression csv ' + CONFIG.run;
		const csv = await upload(csvName, 'name,geometry\nOne,"POLYGON((150 -31,151 -31,151 -30,150 -30,150 -31))"\n', 'one.csv', { keyProperty: 'name' });
		const c = (await listOverlays()).find(x => x.name === csvName);
		check('csv with WKT', csv.status === 200 && c && c.features === 1, csv.status + ' ' + (c ? c.features : csv.text.slice(0, 80)));
		if (c) {
			const d = await fetch('/surveyKPI/shared/overlays/' + c.id, { method: 'DELETE', headers: H });
			check('csv overlay deleted', d.ok && !(await listOverlays()).some(x => x.id === c.id), String(d.status));
		}
		if (o) {
			const f = await fetch('/surveyKPI/shared/overlays/' + o.id + '/file', { headers: H, cache: 'no-store' });
			const text = await f.text();
			let fc = null; try { fc = JSON.parse(text); } catch (e) { fc = null; }
			check('downloaded as GeoJSON', f.ok && /attachment/.test(f.headers.get('Content-Disposition') || '') && fc && fc.features.length === 3
				&& fc.features.every(x => x.properties.code && /Polygon/.test(x.geometry.type)), f.status + ' ' + (fc ? fc.features.length : text.slice(0, 60)));
			const copyName = 'Regression copy ' + CONFIG.run;
			const up = await upload(copyName, text, 'copy.geojson', { keyProperty: 'name' });
			const c2 = (await listOverlays()).find(x => x.name === copyName);
			check('download uploads again', up.status === 200 && c2 && c2.features === 3, up.status + ' ' + (c2 ? c2.features : up.text.slice(0, 80)));
			if (c2) await fetch('/surveyKPI/shared/overlays/' + c2.id, { method: 'DELETE', headers: H });
		}
		result.state = { a, overlay: o ? o.id : 0 };
	}
} else if (CONFIG.part === 'check') {
	const sId = S.a.id;
	const regions = await getJson('/surveyKPI/regions?sId=' + sId);
	check('overlay offered for the map', (regions.overlays || []).some(x => x.id === S.overlay), (regions.overlays || []).map(x => x.name).join(','));
	const fc = await getJson('/surveyKPI/shared/overlays/' + S.overlay + '/features');
	check('preview features', fc.features && fc.features.length === 3, fc.features ? fc.features.length : 'none');
	const langs = await getJson('/surveyKPI/languages/' + sId);
	const lang = typeof langs[0] === 'string' ? langs[0] : (langs[0] || {}).name || 'default';
	const counts = async extra => {
		const r = await fetch('/surveyKPI/results/' + sId + '?qId=-1&fn=none&dateId=-100&lang=' + encodeURIComponent(lang) + '&regionOverlay=' + S.overlay + extra, { headers: H, cache: 'no-store' });
		if (!r.ok) return { status: r.status, text: (await r.text()).slice(0, 120) };
		const d = (await r.json())[0], got = {};
		(d ? d.features : []).sort((x, y) => x.properties.group_label < y.properties.group_label ? -1 : 1)
			.forEach(f => { got[f.properties.group_label] = f.geometry && /Polygon/.test(f.geometry.type) ? f.properties[d.cols[0]] : 'no polygon'; });
		return got;
	};
	const loc = await counts('&selected_geom_question=mo_loc');
	check('by location', JSON.stringify(loc) === JSON.stringify(T.expect.location), JSON.stringify(loc));
	const byName = await counts('&regionMatch=mo_area');
	check('by name, case and spaces ignored', JSON.stringify(byName) === JSON.stringify(T.expect.name), JSON.stringify(byName));
	const bad = await counts('&regionMatch=mo_loc');
	check('location question refused for matching', bad.status >= 400 && /match/i.test(bad.text || ''), JSON.stringify(bad));
	const other = await fetch('/surveyKPI/shared/overlays/999999999/features', { headers: H });
	check('unknown overlay not found', other.status === 404, String(other.status));
}
return finish();
