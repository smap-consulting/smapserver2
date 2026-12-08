package org.smap.sdal.mcp.tools;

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

/*
 * Confirm or reject a suggestion that two people are the same
 */
public class PersonMatchDecideTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "person_match_decide";
	}

	@Override
	public String getTitle() {
		return "Decide whether two people are the same";
	}

	@Override
	public String getDescription() {
		return "Confirm a suggestion, which makes the two people one, or reject it, so they are never suggested or "
				+ "joined again. Ask the user which: it is their judgement, not yours. A confirmed join is undone by "
				+ "separating a mention in the console.";
	}

	@Override
	public String getRequiredScope() {
		return MCPScope.WRITE;
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.ANALYST, Authorise.ADMIN);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		Map<String, Object> schema = schema(
				"match_id", property("integer", "The suggestion, from person_get"),
				"same", property("boolean", "True when they are the same person, false when they are not"));
		schema.put("required", new String[] { "match_id", "same" });
		return schema;
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		int id = intArg(arguments, "match_id", 0);
		if(!arguments.containsKey("same")) {
			return new MCPToolResult("Say whether they are the same person: same true or false.", true);
		}
		boolean same = boolArg(arguments, "same", false);
		int oId = GeneralUtilityMethods.getOrganisationId(ctx.sd, ctx.user);
		try {
			new PersonIndexManager(ctx.localisation).decide(ctx.sd, ctx.cResults, oId, id, same, ctx.user,
					ctx.timezone);
		} catch (ApplicationException e) {
			return new MCPToolResult(e.getMessage(), true);
		}
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("match_id", id);
		data.put("status", same ? PersonIndexManager.CONFIRMED : PersonIndexManager.REJECTED);
		MCPToolResult result = new MCPToolResult(same ? "Confirmed: they are now one person."
				: "Rejected: they will not be suggested or joined again.");
		result.setStructuredContent(data);
		return result;
	}
}
