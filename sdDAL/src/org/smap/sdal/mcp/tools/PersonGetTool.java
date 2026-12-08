package org.smap.sdal.mcp.tools;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.managers.PersonIndexManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.MCPToolResult;
import org.smap.sdal.model.Person;
import org.smap.sdal.model.PersonMention;
import org.smap.sdal.model.PersonSuggestion;

/*
 * A person: the cases they are in and suggestions that they are somebody else too
 */
public class PersonGetTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "person_get";
	}

	@Override
	public String getTitle() {
		return "Get a person's cases";
	}

	@Override
	public String getDescription() {
		return "The cases a person is mentioned in, their role in each, and suggestions that they are the same as "
				+ "another person. Cases you cannot see are counted, not listed. Decide a suggestion with "
				+ "person_match_decide.";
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
		Map<String, Object> schema = schema("person_id", property("integer", "The person, from people_search"));
		schema.put("required", new String[] { "person_id" });
		return schema;
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		int id = intArg(arguments, "person_id", 0);
		int oId = GeneralUtilityMethods.getOrganisationId(ctx.sd, ctx.user);
		Person p;
		try {
			p = new PersonIndexManager(ctx.localisation).getPerson(ctx.sd, ctx.cResults, oId, id, ctx.user,
					ctx.timezone);
		} catch (ApplicationException e) {
			return new MCPToolResult(e.getMessage() + ". Use people_search.", true);
		}

		StringBuilder text = new StringBuilder(text(p.name == null ? "" : p.name)).append(" (person ").append(p.id)
				.append(")");
		List<Map<String, Object>> mentions = new ArrayList<>();
		for(PersonMention m : p.mentions) {
			text.append("\n- ").append(text(m.role.isEmpty() ? "mentioned" : m.role)).append(" in ")
				.append(text(m.surveyName)).append(" (survey ").append(m.sId).append(") ")
				.append(m.key != null ? text(m.key) : "record " + m.prikey)
				.append(", instance ").append(m.instanceid).append(m.closed ? ", closed" : "");
			Map<String, Object> e = new LinkedHashMap<>();
			e.put("mention_id", m.id);
			e.put("role", m.role);
			e.put("name", nz(m.name));
			e.put("dob", nz(m.dob));
			e.put("phone", nz(m.phone));
			e.put("id_number", nz(m.idNumber));
			e.put("email", nz(m.email));
			e.put("survey_id", m.sId);
			e.put("survey", nz(m.surveyName));
			e.put("instance_id", m.instanceid);
			e.put("key", nz(m.key));
			e.put("closed", m.closed);
			mentions.add(e);
		}
		if(p.hidden > 0) {
			text.append("\n").append(p.hidden).append(" more in cases you cannot see.");
		}
		List<Map<String, Object>> suggestions = new ArrayList<>();
		for(PersonSuggestion s : p.suggestions) {
			text.append("\nSuggestion ").append(s.id).append(": may be ").append(text(s.nameB)).append(" (person ")
				.append(s.personB).append("), score ").append(String.format("%.2f", s.score));
			Map<String, Object> e = new LinkedHashMap<>();
			e.put("match_id", s.id);
			e.put("person_id", s.personB);
			e.put("name", nz(s.nameB));
			e.put("score", s.score);
			suggestions.add(e);
		}
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("person_id", p.id);
		data.put("name", nz(p.name));
		data.put("mentions", mentions);
		data.put("hidden", p.hidden);
		data.put("suggestions", suggestions);
		data.put("contact_status", nz(p.contactStatus));
		MCPToolResult result = new MCPToolResult(text.toString());
		result.setStructuredContent(data);
		return result;
	}

	private String nz(String s) {
		return s == null ? "" : s;
	}
}
