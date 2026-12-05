// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

import java.io.File;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Base64;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.text.PDFTextStripper;

/** One page-tree traversal per order. Empty pages keep their physical slot. */
class PdfBoxPages extends PDFTextStripper {
    private final List<String> pages = new ArrayList<>();
    private final StringWriter buffer = new StringWriter();

    PdfBoxPages(boolean positional) throws IOException {
        setSortByPosition(positional);
        setLineSeparator("\n");
        setPageStart("");
        setPageEnd("");
    }

    @Override
    protected void endPage(PDPage page) throws IOException {
        super.endPage(page);
        fillBlankPages(getCurrentPageNo() - 1);
        pages.add(buffer.toString());
        buffer.getBuffer().setLength(0);
    }

    private void fillBlankPages(int count) {
        while (pages.size() < count) {
            pages.add("");
        }
    }

    public static void main(String[] args) throws IOException {
        try (PDDocument document = Loader.loadPDF(new File(args[0]))) {
            for (boolean positional : new boolean[]{false, true}) {
                PdfBoxPages reader = new PdfBoxPages(positional);
                reader.writeText(document, reader.buffer);
                // PDFBox advances its one-based counter for every visited leaf,
                // including trailing pages without a Contents entry.
                reader.fillBlankPages(reader.getCurrentPageNo() - 1);
                if (!positional) {
                    System.out.println(reader.pages.size());
                }
                for (String page : reader.pages) {
                    System.out.println(Base64.getEncoder().encodeToString(
                            page.getBytes(StandardCharsets.UTF_8)));
                }
            }
        }
    }
}
