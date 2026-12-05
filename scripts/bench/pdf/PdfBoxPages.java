// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

import java.io.File;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.text.PDFTextStripper;

/** One page-tree traversal per order. Empty pages keep their physical slot. */
class PdfBoxPages extends PDFTextStripper {
    private final String[] pages;
    private final StringWriter buffer = new StringWriter();

    PdfBoxPages(int count, boolean positional) throws IOException {
        pages = new String[count];
        Arrays.fill(pages, "");
        setSortByPosition(positional);
        setLineSeparator("\n");
        setPageStart("");
        setPageEnd("");
    }

    @Override
    protected void endPage(PDPage page) throws IOException {
        super.endPage(page);
        pages[getCurrentPageNo() - 1] = buffer.toString();
        buffer.getBuffer().setLength(0);
    }

    public static void main(String[] args) throws IOException {
        try (PDDocument document = Loader.loadPDF(new File(args[0]))) {
            int count = document.getNumberOfPages();
            System.out.println(count);
            for (boolean positional : new boolean[]{false, true}) {
                PdfBoxPages reader = new PdfBoxPages(count, positional);
                reader.writeText(document, reader.buffer);
                for (String page : reader.pages) {
                    System.out.println(Base64.getEncoder().encodeToString(
                            page.getBytes(StandardCharsets.UTF_8)));
                }
            }
        }
    }
}
