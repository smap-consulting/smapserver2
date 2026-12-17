package org.smap.sdal.mcp.tools;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.managers.PersonIndexManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.MCPToolResult;
import org.smap.sdal.model.PersonSearchResult;

/*
 * People mentioned in cases, by name, phone, id number or email
 */
public class PeopleSearchTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "people_search";
	}

	@Override
	public String getTitle() {
		return "Find people in cases";
	}

	@Override
	public String getDescription() {
		return "People mentioned in cases, found by a similar name or the same phone, id number or email. With no "
				+ "query, the people with suggestions to review. Only people in cases you can see. Use person_get "
				+ "for a person's cases.";
	}

	@Override
	public String getRequiredScope() {
		return MCPScope.READ;
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.ANALYST, Authorise.ADMIN);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		return schema("query", property("string", "Optional. A name, phone, id number or email"));
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		String q = stringArg(arguments, "query");
		int oId = GeneralUtilityMethods.getOrganisationId(ctx.sd, ctx.user);
		ArrayList<PersonSearchResult> people = new PersonIndexManager(ctx.localisation).search(ctx.sd, ctx.cResults,
				oId, q, ctx.user, ctx.timezone);

		StringBuilder text = new StringBuilder();
		List<Map<String, Object>> list = new ArrayList<>();
		if(people.isEmpty()) {
			text.append(q == null || q.trim().isEmpty() ? "No suggestions to review." : "Nobody found.");
		}
		for(PersonSearchResult p : people) {
			text.append("\n- ").append(p.id).append(": ").append(text(p.name))
				.append(", ").append(p.cases).append(p.cases == 1 ? " case" : " cases");
			if(!p.roles.isEmpty()) {
				text.append(" as ").append(text(p.roles));
			}
			if(p.suggested) {
				text.append(", has suggestions to review");
			}
			Map<String, Object> m = new LinkedHashMap<>();
			m.put("person_id", p.id);
			m.put("name", p.name);
			m.put("roles", p.roles);
			m.put("cases", p.cases);
			m.put("suggested", p.suggested);
			list.add(m);
		}
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("people", list);
		MCPToolResult result = new MCPToolResult(text.toString().trim());
		result.setStructuredContent(data);
		return result;
	}
}
