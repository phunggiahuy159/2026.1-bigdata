# Defense slides: pdflatex twice (the section progress bar is read from the .aux file).
# Output: main.pdf here and a copy in docs/slides/ScamRadarVN-slides.pdf.
# Figures: docs/slides/figures-src/build.sh redraws figures/ (committed, so a LaTeX install is enough).

LATEX = pdflatex -interaction=nonstopmode -halt-on-error -file-line-error

.PHONY: slides clean

slides: main.pdf
	cp main.pdf ../ScamRadarVN-slides.pdf

main.pdf: main.tex srslides.sty $(wildcard figures/*)
	$(LATEX) main.tex >/dev/null || (tail -40 main.log; exit 1)
	$(LATEX) main.tex >/dev/null || (tail -40 main.log; exit 1)

clean:
	rm -f main.aux main.log main.out main.toc main.pdf
