(function () {
  "use strict";

  const topbar = document.querySelector(".topbar");
  const navLinks = document.querySelector(".nav-links");
  const menuToggle = document.querySelector(".menu-toggle");
  const sidebar = document.querySelector(".sidebar");
  const content = document.querySelector(".content");

  // Mobile top navigation.
  if (menuToggle && navLinks) {
    menuToggle.addEventListener("click", function () {
      const open = navLinks.classList.toggle("open");
      menuToggle.setAttribute("aria-expanded", String(open));
      if (sidebar) sidebar.classList.remove("open");
    });
  }

  // Small screens hide the sidebar; give the reader a way to open it.
  if (content && sidebar && window.matchMedia("(max-width: 820px)").matches) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "btn btn-ghost btn-sm";
    button.textContent = "Sections";
    button.style.marginBottom = "18px";
    button.addEventListener("click", function () {
      sidebar.classList.toggle("open");
      navLinks && navLinks.classList.remove("open");
    });
    content.insertBefore(button, content.firstChild);
  }

  // Close the mobile sidebar after following an anchor.
  if (sidebar) {
    sidebar.addEventListener("click", function (event) {
      if (event.target.closest("a") && window.matchMedia("(max-width: 820px)").matches) {
        sidebar.classList.remove("open");
      }
    });
  }

  // Copy buttons. A button may name its target with data-copy="#selector";
  // otherwise it copies the nearest <pre>.
  document.querySelectorAll("[data-copy]").forEach(function (button) {
    button.addEventListener("click", function () {
      const selector = button.getAttribute("data-copy");
      let source = null;
      if (selector && selector !== "true") {
        source = document.querySelector(selector);
      }
      if (!source) {
        const card = button.closest(".code-card") || button.parentElement;
        source = card ? card.querySelector("pre") : null;
      }
      if (!source) return;

      const text = source.innerText;
      const done = function () {
        const previous = button.textContent;
        button.textContent = "Copied";
        button.disabled = true;
        window.setTimeout(function () {
          button.textContent = previous || "Copy";
          button.disabled = false;
        }, 1200);
      };

      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).then(done, function () {});
      } else {
        const area = document.createElement("textarea");
        area.value = text;
        area.style.position = "fixed";
        area.style.opacity = "0";
        document.body.appendChild(area);
        area.select();
        try {
          document.execCommand("copy");
          done();
        } catch (error) {
          /* ignore */
        }
        document.body.removeChild(area);
      }
    });
  });

  // Highlight the current section in the sidebar.
  const sectionLinks = Array.from(
    document.querySelectorAll('.sidebar a[href^="#"]')
  );
  const sections = sectionLinks
    .map(function (link) {
      const id = link.getAttribute("href").slice(1);
      return document.getElementById(id);
    })
    .filter(Boolean);

  if (sections.length && "IntersectionObserver" in window) {
    const byId = new Map();
    sectionLinks.forEach(function (link) {
      byId.set(link.getAttribute("href").slice(1), link);
    });

    const observer = new IntersectionObserver(
      function (entries) {
        entries.forEach(function (entry) {
          if (!entry.isIntersecting) return;
          sectionLinks.forEach(function (link) {
            link.classList.remove("active");
          });
          const link = byId.get(entry.target.id);
          if (link) link.classList.add("active");
        });
      },
      { rootMargin: "-70px 0px -70% 0px", threshold: 0.01 }
    );

    sections.forEach(function (section) {
      observer.observe(section);
    });
  }

  // Subtle elevation once the page scrolls.
  if (topbar) {
    const onScroll = function () {
      topbar.style.boxShadow =
        window.scrollY > 8 ? "0 6px 20px rgba(16,24,20,0.06)" : "none";
    };
    window.addEventListener("scroll", onScroll, { passive: true });
    onScroll();
  }

  // Keep the footer honest without a build step.
  document.querySelectorAll("[data-year]").forEach(function (node) {
    node.textContent = String(new Date().getFullYear());
  });
})();
