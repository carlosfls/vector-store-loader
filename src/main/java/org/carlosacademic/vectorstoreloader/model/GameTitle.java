package org.carlosacademic.vectorstoreloader.model;

public record GameTitle(String title) {

    public String getNormalizedTitle() {
        return title.toLowerCase().replace(" ", "_");
    }
}
