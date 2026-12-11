package org.smap.sdal.model;

import java.util.ArrayList;

/*
 * A map overlay: a set of named polygons, such as provinces or districts, shared by an organisation.
 * Dashboard maps can group their records by its polygons, by location or by matching an answer to a polygon's name.
 */
public class MapOverlay {
	public int id;
	public String name;
	public String description;
	public String fileName;
	public String keyProperty;		// The property that names each polygon, matched against answers
	public String labelProperty;	// The property shown for each polygon, the key if not set
	public ArrayList<String> properties = new ArrayList<>();	// The properties the polygons have
	public int features;			// Number of polygons
	public String changedBy;
	public String changedTs;
}
