# Defense slides: Beamer (Madrid theme, fontspec), built with tectonic, which fetches the packages it needs
# and reruns until the frame count and references settle. pdflatex is not used.
# Output: main.pdf here and a copy in docs/slides/ScamRadarVN-slides.pdf; main.log is kept for checking.
# Figures: docs/slides/figures-src/build.sh redraws figures/ (committed, so tectonic is enough).

TECTONIC ?= tectonic

.PHONY: slides clean

slides: main.pdf
	cp main.pdf ../ScamRadarVN-slides.pdf

main.pdf: main.tex $(wildcard figures/*)
	$(TECTONIC) --keep-logs main.tex

clean:
	rm -f main.log main.pdf
