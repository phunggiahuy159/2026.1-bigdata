report: ## pdflatex twice (table of contents) -> main.pdf
	pdflatex -interaction=nonstopmode -halt-on-error main.tex >/dev/null
	pdflatex -interaction=nonstopmode -halt-on-error main.tex >/dev/null
	@echo built $(CURDIR)/main.pdf

clean:
	rm -f *.aux *.log *.out *.toc main.pdf

.PHONY: report clean
