// Tasks made by a rule from new submissions.  Parts:
//   setup   the source and target surveys, and a group with a simple filter and one with an advanced filter
//   submit  one record that each filter passes and one that neither does
//   check   each group made a task for its record only, with the rule's settings.  Tasks are made by a background
//           process, so this is pending until they are there.
const me = CONFIG.user;
const label = kind => kind + '-' + CONFIG.run;		// Each run's own names, as the guidance shows them
if (CONFIG.part === 'setup') {
	const src = await ensureSurvey(T.source), tgt = await ensureSurvey(T.target);
	if (src && tgt) {
		const meId = await userId(me);
		const q = (await getJson('/surveyKPI/questionList/' + src.id + '/language?exc_read_only=false')).find(x => x.name === 'r_kind');
		const groups = {};
		for (const g of T.groups) {
			const filter = g.filter.advanced ? { advanced: g.filter.advanced } : { qType: 'select1', qId: Number(q.id), oValue: g.filter.simple, lang: 'language' };
			groups[g.name] = await ensureTaskGroup({ task_group_name: g.name, source_project: CONFIG.project, survey_name: T.target.name, target_survey_id: tgt.id,
				user_id: meId, role_id: 0, fixed_role_id: 0, source_survey_id: src.id, source_survey_name: T.source.name,
				address_columns: [{ selected: true, name: 'r_name', isBarcode: false, isMedia: false }],
				blank: true, prepopulate: false, update_results: false, filter, add_current: false, add_future: true, complete_all: false, assign_auto: false,
				taskStart: -1, ...T.rule, emailDetails: { subject: '', content: '' } });
			check(g.name, groups[g.name], groups[g.name]);
			if (groups[g.name]) await clearTasks(groups[g.name], g.name + ': tasks');
			const d = groups[g.name] ? await getJson('/surveyKPI/tasks/taskgroup/details/' + groups[g.name]) : {};
			check(g.name + ': rule on the source survey', d.source_s_id === src.id && d.target_s_id === tgt.id, JSON.stringify(d).slice(0, 100));
		}
		result.state = { src, tgt, groups, meId };
	}
} else if (CONFIG.part === 'submit') {
	for (const r of T.records) {
		check('record ' + r.kind, await submit(S.src.ident, inst(r.kind), { r_name: label(r.kind), r_kind: r.kind, r_loc: r.loc }));
	}
	result.state = { submitted: Date.now() };
} else if (CONFIG.part === 'check') {
	const mineOf = async tg => (await taskList(tg)).filter(t => String(t.guidance || t.address || '').indexOf(String(CONFIG.run)) >= 0);
	const ready = await waitFor(async () => { for (const g of T.groups) if (!(await mineOf(S.groups[g.name])).length) return false; return true; }, 30000, 5000);
	result.pending = !ready;
	if (ready) {
		await sleep(5000);
		for (const g of T.groups) {
			const tasks = await mineOf(S.groups[g.name]);
			const text = t => String(t.guidance || '') + String(t.address || '');
			check(g.name + ': one task, for the record the filter passes', tasks.length === 1 && text(tasks[0]).indexOf(label(g.fires)) >= 0,
				tasks.map(text).join(' | ').slice(0, 120));
			const t = tasks[0];
			if (!t) continue;
			const rec = T.records.find(r => r.kind === g.fires);
			const [lat, lon] = rec.loc.split(' ').map(Number);
			check(g.name + ': name from the group, project and survey', t.name === g.name + ' : A project : ' + T.target.name, t.name);
			check(g.name + ': in the target survey, assigned as the rule says', t.survey_ident === S.tgt.ident && t.assignee === S.meId, t.survey_ident + ' ' + t.assignee_ident);
			check(g.name + ': answers as guidance', text(t).indexOf(label(g.fires)) >= 0, text(t).slice(0, 80));
			check(g.name + ': location from the source', Math.abs(t.lon - lon) < 1e-4 && Math.abs(t.lat - lat) < 1e-4, t.lon + ' ' + t.lat);
			const from = new Date(t.from.replace(' ', 'T') + 'Z').getTime(), to = new Date(t.to.replace(' ', 'T') + 'Z').getTime();
			const after = (from - S.submitted) / 3600e3;
			check(g.name + ': starts ' + T.rule.taskAfter + ' hours after the submission', Math.abs(after - T.rule.taskAfter) < 0.2, after.toFixed(2) + ' hours');
			check(g.name + ': lasts ' + T.rule.taskDuration + ' hours', Math.abs((to - from) / 3600e3 - T.rule.taskDuration) < 0.01, ((to - from) / 3600e3).toFixed(2) + ' hours');
			check(g.name + ': show distance', t.show_dist === T.rule.show_dist, t.show_dist);
		}
		const all = [];
		for (const g of T.groups) all.push(...await mineOf(S.groups[g.name]));
		check('no task for the record neither filter passes', !all.some(t => String(t.guidance || '').indexOf(label('no')) >= 0));
	}
}
return finish();
