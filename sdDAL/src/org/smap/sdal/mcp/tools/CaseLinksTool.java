package org.smap.sdal.mcp.tools;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.managers.CaseLinkManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpData;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.CaseLink;
import org.smap.sdal.model.CaseLinks;
import org.smap.sdal.model.MCPToolResult;

/*
 * The links of a case to other cases
 */
public class CaseLinksTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "case_links";
	}

	@Override
	public String getTitle() {
		return "List the links of a case";
	}

	@Override
	public String getDescription() {
		return "The cases linked to a case: related, duplicate of, has duplicate, parent of or child of. Links to "
				+ "records you cannot see are counted, not listed.";
	}

	@Override
	public String getRequiredScope() {
		return MCPScope.READ;
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.ANALYST, Authorise.ADMIN, Authorise.MANAGE, Authorise.VIEW_DATA);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		Map<String, Object> schema = schema(
				"survey_id", property("integer", "The case's survey"),
				"instance_id", property("string", "Any version of the case's record"));
		schema.put("required", new String[] { "survey_id", "instance_id" });
		return schema;
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		int surveyId = intArg(arguments, "survey_id", 0);
		if(surveyId <= 0 || McpData.surveyById(ctx, surveyId) == null) {
			return new MCPToolResult("No such survey, or you do not have access to it. Use survey_list.", true);
		}
		CaseLinks links;
		try {
			links = new CaseLinkManager(ctx.localisation).getLinks(ctx.sd, ctx.cResults, surveyId,
					stringArg(arguments, "instance_id"), ctx.user, ctx.timezone);
		} catch (ApplicationException e) {
			return new MCPToolResult(e.getMessage(), true);
		}
		StringBuilder text = new StringBuilder();
		if(links.links.isEmpty()) {
			text.append("No links you can see.");
		}
		for(CaseLink l : links.links) {
			text.append("\n- ").append(l.id).append(": ").append(l.relation.replace('_', ' ')).append(" ")
				.append(text(l.surveyName)).append(" (survey ").append(l.sId).append(") ")
				.append(l.key != null ? text(l.key) : "record " + l.prikey)
				.append(", instance ").append(l.instanceid)
				.append(l.closed ? ", closed" : "")
				.append(", linked by ").append(text(l.createdBy)).append(" at ").append(l.createdAt);
			if(l.note != null) {
				text.append(" - ").append(text(l.note));
			}
		}
		if(links.hidden > 0) {
			text.append("\n").append(links.hidden).append(" more linked to records you cannot see.");
		}
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("links", links.links);
		data.put("hidden", links.hidden);
		MCPToolResult result = new MCPToolResult(text.toString().trim());
		result.setStructuredContent(data);
		return result;
	}
}
