package org.smap.sdal.ingest;

/*
This file is part of SMAP.

SMAP is free software: you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

SMAP is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with SMAP.  If not, see <http://www.gnu.org/licenses/>.

*/

import java.io.StringWriter;
import java.util.Map;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;

/*
 * The XML a form would have submitted for a record read from a report file.  Only the questions with a value
 * are included, each at its path in the form so that a question in a group is inside the group's element
 */
public class InstanceXmlBuilder {

	/*
	 * paths: question name to its path, for example /main/group/question, as SurveyTemplate.getQuestionPaths gives
	 */
	public static String build(String surveyIdent, int version, String instanceId,
			Map<String, String> values, Map<String, String> paths) throws Exception {

		DocumentBuilder b = GeneralUtilityMethods.getDocumentBuilderFactory().newDocumentBuilder();
		Document doc = b.newDocument();
		Element root = doc.createElement("main");
		root.setAttribute("id", surveyIdent);
		root.setAttribute("version", String.valueOf(version));
		doc.appendChild(root);

		for(Map.Entry<String, String> e : values.entrySet()) {
			String path = paths.get(e.getKey());
			if(path == null || !path.startsWith("/main/")) {
				throw new ApplicationException("No path for question " + e.getKey());
			}
			String [] parts = path.substring("/main/".length()).split("/");
			Element parent = root;
			for(int i = 0; i < parts.length - 1; i++) {
				parent = child(doc, parent, parts[i]);
			}
			Element q = doc.createElement(parts[parts.length - 1]);
			q.setTextContent(e.getValue());
			parent.appendChild(q);
		}

		Element meta = child(doc, root, "meta");
		Element id = doc.createElement("instanceID");
		id.setTextContent(instanceId);
		meta.appendChild(id);

		Transformer t = TransformerFactory.newInstance().newTransformer();
		t.setOutputProperty(OutputKeys.INDENT, "yes");
		StringWriter out = new StringWriter();
		t.transform(new DOMSource(doc), new StreamResult(out));
		return out.toString();
	}

	/*
	 * The child element with this name, added if there is not one
	 */
	private static Element child(Document doc, Element parent, String name) {
		for(Node n = parent.getFirstChild(); n != null; n = n.getNextSibling()) {
			if(n instanceof Element && n.getNodeName().equals(name)) {
				return (Element) n;
			}
		}
		Element e = doc.createElement(name);
		parent.appendChild(e);
		return e;
	}
}
